package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

/**
 * Implementa a recuperação parcial ({@link #recuperar}) e a recuperação total ({@link #recuperarTudo}).
 *
 * Regras críticas:
 * - {@code recuperar(lsnDe, lsnAte)} NUNCA lê {@code selados/} nem {@code registos.log}.
 * - O hash {@code SHA-256(dados) == chunkId} é verificado SEMPRE antes de decifrar (chunks e manifestos).
 * - Nenhum lock do {@link Catalog} ou {@link ReplicaRegistry} é mantido durante esperas de rede.
 */
public final class Recovery {

    public record ChunkObtido(String replicaOrigem,
                              String chunkId,
                              int versaoChave,
                              String saltB64,
                              String nonceB64,
                              byte[] ciphertext,
                              byte[] plaintext) {}

    public record ResultadoRecuperacao(List<Registo> registos,
                                       Map<String, String> replicasUsadas,
                                       List<String> falhasIntegridade,
                                       List<String> intervalosEmFalta) {}

    public record ResultadoRecuperacaoTotal(long versaoManifestoEscolhida,
                                            long lsnDe,
                                            long lsnAte,
                                            int totalRegistos,
                                            int chunksRecuperados,
                                            int chunksEmFalta,
                                            List<String> falhasIntegridade) {}

    private record ManifestoRecebido(String replica, Wire.ManifestoMsg msg) {}

    private final byte[] masterKey;
    private final Catalog catalog;
    private final ReplicaRegistry replicaRegistry;
    private final PubSubHub hub;
    private final DesafioStore desafioStore;
    private final Path logFile;
    private final Consumer<String> logger;
    private final LongConsumer onLsnRecuperado;
    private final BiConsumer<String, List<String>> onInventarioRecuperacao;
    private final Runnable onCatalogoReconstruido;

    private final AtomicLong seqPedido = new AtomicLong(1L);
    private final ConcurrentMap<String, CompletableFuture<Wire.DataMsg>> pendentesData = new ConcurrentHashMap<>();

    // Estado temporário durante recuperarTudo()
    private volatile List<ManifestoRecebido> coletorManifestos = null;
    private volatile CompletableFuture<ManifestoRecebido> primeiroManifestoValido = null;
    private volatile String pedidoInventarioAtivo = null;
    private volatile ConcurrentMap<String, List<String>> coletorInventarios = null;

    public Recovery(byte[] masterKey,
                    Catalog catalog,
                    ReplicaRegistry replicaRegistry,
                    PubSubHub hub,
                    DesafioStore desafioStore,
                    Path logFile,
                    Consumer<String> logger,
                    LongConsumer onLsnRecuperado,
                    BiConsumer<String, List<String>> onInventarioRecuperacao,
                    Runnable onCatalogoReconstruido) {
        this.masterKey = Objects.requireNonNull(masterKey, "masterKey");
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.replicaRegistry = Objects.requireNonNull(replicaRegistry, "replicaRegistry");
        this.hub = Objects.requireNonNull(hub, "hub");
        this.desafioStore = desafioStore;
        this.logFile = Objects.requireNonNull(logFile, "logFile");
        this.logger = (logger != null) ? logger : (s -> {});
        this.onLsnRecuperado = (onLsnRecuperado != null) ? onLsnRecuperado : (v -> {});
        this.onInventarioRecuperacao = (onInventarioRecuperacao != null) ? onInventarioRecuperacao : ((r, c) -> {});
        this.onCatalogoReconstruido = (onCatalogoReconstruido != null) ? onCatalogoReconstruido : (() -> {});
    }

    public String novoPedido() {
        return "p" + seqPedido.getAndIncrement();
    }

    // =================  CALLBACKS DE RESPOSTAS DO HUB  =================

    /** Chamado pelo LeaderBot ao receber DATA em tpf-lider. Descarta respostas atrasadas/desconhecidas. */
    public void onData(String idAutenticado, Wire.DataMsg msg) {
        if (!msg.replica().equals(idAutenticado)) {
            logger.accept("ERRO;DATA-id-divergente;" + idAutenticado + ";" + msg.replica());
            return;
        }
        CompletableFuture<Wire.DataMsg> fut = pendentesData.get(msg.pedido());
        if (fut != null) {
            fut.complete(msg);
        }
    }

    /** Chamado pelo LeaderBot ao receber MANIFESTO em tpf-lider durante recuperarTudo(). */
    public void onManifestoResposta(String idAutenticado, Wire.ManifestoMsg msg) {
        List<ManifestoRecebido> col = this.coletorManifestos;
        if (col == null) {
            return;
        }
        ManifestoRecebido rec = new ManifestoRecebido(idAutenticado, msg);
        col.add(rec);

        // Falha 5 injetada: sinaliza imediatamente ao receber o primeiro manifesto que autentica
        CompletableFuture<ManifestoRecebido> primeiro = this.primeiroManifestoValido;
        if (primeiro != null && !primeiro.isDone()) {
            if (autenticaManifesto(rec) != null) {
                primeiro.complete(rec);
            }
        }
    }

    /** Chamado pelo LeaderBot ao receber INVENTARIO em tpf-lider. */
    public void onInventarioResposta(String idAutenticado, Wire.InventarioMsg msg) {
        String ativo = this.pedidoInventarioAtivo;
        ConcurrentMap<String, List<String>> col = this.coletorInventarios;
        if (ativo != null && col != null && ativo.equals(msg.pedido())) {
            col.put(idAutenticado, msg.chunkIds());
        }
    }

    // =================  OBTENÇÃO E VERIFICAÇÃO DE CHUNK  =================

    /**
     * Pede um chunk às réplicas não MORTA ordenadas pelo tempo de resposta dos últimos heartbeats.
     * Verifica SHA-256(dados) == chunkId ANTES de chamar ChunkCrypto.open.
     */
    public ChunkObtido pedirChunk(String chunkId) {
        return pedirChunk(chunkId, new ArrayList<>(), true);
    }

    /**
     * Obtém um chunk apenas verificando o SHA-256 (sem precisar decifrar), usado pela reparação
     * quando selados/ já não tem o ficheiro.
     */
    public ChunkObtido pedirChunkParaReparacao(String chunkId) {
        return pedirChunk(chunkId, new ArrayList<>(), false);
    }

    public ChunkObtido pedirChunk(String chunkId, List<String> falhasIntegridadeOut, boolean decifrar) {
        Set<String> copias = catalog.copias(chunkId);
        List<String> ordenadas = replicaRegistry.ordenarPorTempoResposta(copias);

        for (String replica : ordenadas) {
            String pedido = novoPedido();
            CompletableFuture<Wire.DataMsg> future = new CompletableFuture<>();
            pendentesData.put(pedido, future);

            try {
                String fetch = new Wire.FetchMsg(pedido, chunkId).encode();
                hub.publish(Wire.topicoReplica(replica), fetch);

                Wire.DataMsg data;
                try {
                    data = future.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                } catch (TimeoutException te) {
                    // Timeout: tenta a réplica seguinte SEM registar INTEGRIDADE
                    continue;
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return null;
                } catch (ExecutionException ee) {
                    continue;
                }

                if (!data.chunkId().equalsIgnoreCase(chunkId)) {
                    logger.accept("INTEGRIDADE;" + chunkId + ";" + replica);
                    falhasIntegridadeOut.add(chunkId + "@" + replica + " (chunkId divergente)");
                    continue;
                }

                byte[] dados;
                byte[] salt;
                byte[] nonce;
                try {
                    dados = Base64.getDecoder().decode(data.dadosB64());
                    salt = Base64.getDecoder().decode(data.saltB64());
                    nonce = Base64.getDecoder().decode(data.nonceB64());
                } catch (IllegalArgumentException badB64) {
                    logger.accept("INTEGRIDADE;" + chunkId + ";" + replica);
                    falhasIntegridadeOut.add(chunkId + "@" + replica + " (Base64 inválido)");
                    continue;
                }

                // 1. OBRIGATÓRIO: verificar SHA-256(dados) == chunkId ANTES de decifrar
                if (!ChunkCrypto.verificarHash(chunkId, dados)) {
                    logger.accept("INTEGRIDADE;" + chunkId + ";" + replica);
                    falhasIntegridadeOut.add(chunkId + "@" + replica + " (hash inválido)");
                    try { catalog.removerReplica(chunkId, replica); } catch (IOException ignored) {}
                    continue;
                }

                byte[] plaintext = null;
                if (decifrar) {
                    try {
                        // 2. Decifra e valida versão de chave, AAD e tag GCM
                        plaintext = ChunkCrypto.open(chunkId, data.versaoChave(), salt, nonce, dados, masterKey);
                    } catch (Exception ex) {
                        logger.accept("INTEGRIDADE;" + chunkId + ";" + replica);
                        falhasIntegridadeOut.add(chunkId + "@" + replica + " (GCM/AAD inválido)");
                        try { catalog.removerReplica(chunkId, replica); } catch (IOException ignored) {}
                        continue;
                    }
                }

                return new ChunkObtido(replica, chunkId, data.versaoChave(),
                        data.saltB64(), data.nonceB64(), dados, plaintext);
            } finally {
                pendentesData.remove(pedido);
            }
        }

        logger.accept("ERRO;chunk-irrecuperavel;" + chunkId);
        return null;
    }

    // =================  RECUPERAÇÃO PARCIAL (/recuperar)  =================

    /**
     * Recupera todos os registos no intervalo [lsnDe, lsnAte], ordenados por LSN,
     * lendo exclusivamente a partir das réplicas (nunca lê selados/ nem registos.log).
     */
    public List<Registo> recuperar(long lsnDe, long lsnAte) {
        return recuperarComDetalhes(lsnDe, lsnAte).registos();
    }

    public ResultadoRecuperacao recuperarComDetalhes(long lsnDe, long lsnAte) {
        List<EntradaCatalogo> chunks = catalog.chunksEntre(lsnDe, lsnAte);
        TreeMap<Long, Registo> porLsn = new TreeMap<>();
        Map<String, String> replicasUsadas = new LinkedHashMap<>();
        List<String> falhasIntegridade = new ArrayList<>();
        List<String> intervalosEmFalta = new ArrayList<>();

        for (EntradaCatalogo e : chunks) {
            ChunkObtido obtido = pedirChunk(e.getChunkId(), falhasIntegridade, true);
            if (obtido == null) {
                long fDe = Math.max(lsnDe, e.getLsnDe());
                long fAte = Math.min(lsnAte, e.getLsnAte());
                String falta = fDe + ".." + fAte;
                intervalosEmFalta.add(falta);
                logger.accept("ERRO;lsn-em-falta;" + falta + ";" + e.getChunkId());
                continue;
            }

            replicasUsadas.put(e.getChunkId(), obtido.replicaOrigem());
            try {
                List<Registo> lista = Chunk.desserializar(obtido.plaintext());
                for (Registo r : lista) {
                    if (r.getLsn() >= lsnDe && r.getLsn() <= lsnAte) {
                        porLsn.put(r.getLsn(), r);
                    }
                }
            } catch (IOException ex) {
                logger.accept("ERRO;desserializacao;" + e.getChunkId() + ";" + ex.getMessage());
                intervalosEmFalta.add(Math.max(lsnDe, e.getLsnDe()) + ".." + Math.min(lsnAte, e.getLsnAte()));
            }
        }

        // Verifica lacunas no intervalo [lsnDe, lsnAte] (ex.: LSNs fora de chunks selados)
        if (chunks.isEmpty() && lsnDe <= lsnAte) {
            String falta = lsnDe + ".." + lsnAte;
            intervalosEmFalta.add(falta);
            logger.accept("ERRO;lsn-em-falta;" + falta + ";sem-chunk");
        } else {
            long cursor = lsnDe;
            for (EntradaCatalogo e : chunks) {
                if (e.getLsnDe() > cursor) {
                    long fAte = Math.min(lsnAte, e.getLsnDe() - 1);
                    if (cursor <= fAte) {
                        String falta = cursor + ".." + fAte;
                        intervalosEmFalta.add(falta);
                        logger.accept("ERRO;lsn-em-falta;" + falta + ";sem-chunk");
                    }
                }
                cursor = Math.max(cursor, e.getLsnAte() + 1);
            }
            if (cursor <= lsnAte) {
                String falta = cursor + ".." + lsnAte;
                intervalosEmFalta.add(falta);
                logger.accept("ERRO;lsn-em-falta;" + falta + ";sem-chunk");
            }
        }

        return new ResultadoRecuperacao(
                new ArrayList<>(porLsn.values()),
                replicasUsadas,
                falhasIntegridade,
                intervalosEmFalta
        );
    }

    // =================  RECUPERAÇÃO TOTAL (recuperarTudo)  =================

    /**
     * Reconstrói {@code catalogo.txt} e {@code registos.log} a partir apenas de {@code master.key}
     * e {@code replicas.txt}, recolhendo manifestos em {@code tpf-ctl} durante {@link Wire#ESPERA_MANIFESTO_MS}.
     */
    public ResultadoRecuperacaoTotal recuperarTudo() throws Exception {
        List<String> falhasIntegridade = new ArrayList<>();

        // 0. Aguarda que pelo menos uma réplica autenticada subscreva tpf-ctl (aceitar ligações de replicas.txt)
        long limiteLigacao = System.currentTimeMillis() + Math.max(Wire.ESPERA_MANIFESTO_MS * 2L, 15000L);
        while (hub.contarSubscritores(Wire.TOPICO_CTL) == 0 && System.currentTimeMillis() < limiteLigacao) {
            Thread.sleep(100L);
        }

        // 1. Prepara recolha de manifestos e difunde MANIFESTO? em tpf-ctl durante ESPERA_MANIFESTO_MS
        long inicio = System.currentTimeMillis();
        List<ManifestoRecebido> recebidos = Collections.synchronizedList(new ArrayList<>());
        this.coletorManifestos = recebidos;
        CompletableFuture<ManifestoRecebido> primeiroFut = Wire.isFalhaPrimeiroManifesto()
                ? new CompletableFuture<>()
                : null;
        this.primeiroManifestoValido = primeiroFut;

        String pedidoMan = novoPedido();
        String msgManReq = new Wire.ManifestoReqMsg(pedidoMan).encode();

        try {
            long fimEspera = inicio + Wire.ESPERA_MANIFESTO_MS;
            long proximoEnvio = 0L;
            while (System.currentTimeMillis() < fimEspera) {
                long agora = System.currentTimeMillis();
                if (agora >= proximoEnvio) {
                    hub.publish(Wire.TOPICO_CTL, msgManReq);
                    proximoEnvio = agora + 500L;
                }
                if (primeiroFut != null && primeiroFut.isDone()) {
                    // Falha 5: aceita imediatamente o primeiro manifesto válido recebido
                    break;
                }
                long restante = Math.min(150L, Math.max(1L, fimEspera - System.currentTimeMillis()));
                Thread.sleep(restante);
            }
        } finally {
            this.coletorManifestos = null;
            this.primeiroManifestoValido = null;
        }

        // 2. Abre cada manifesto (hash ANTES de decifrar) e escolhe a versão mais alta que autentica
        Catalog.ManifestoConteudo melhorConteudo = null;
        long melhorVersao = -1L;

        if (Wire.isFalhaPrimeiroManifesto() && primeiroFut != null && primeiroFut.isDone()) {
            ManifestoRecebido primeiro = primeiroFut.getNow(null);
            if (primeiro != null) {
                Catalog.ManifestoConteudo c = autenticaManifesto(primeiro);
                if (c != null) {
                    melhorConteudo = c;
                    melhorVersao = c.versao();
                }
            }
        } else {
            List<ManifestoRecebido> snapshot;
            synchronized (recebidos) {
                snapshot = new ArrayList<>(recebidos);
            }
            for (ManifestoRecebido rec : snapshot) {
                Catalog.ManifestoConteudo c = autenticaManifesto(rec);
                if (c == null) {
                    logger.accept("INTEGRIDADE;manifesto;" + rec.replica());
                    falhasIntegridade.add("manifesto@" + rec.replica());
                    continue;
                }
                if (c.versao() > melhorVersao) {
                    melhorVersao = c.versao();
                    melhorConteudo = c;
                }
            }
        }

        if (melhorConteudo == null) {
            logger.accept("ERRO;recuperarTudo-sem-manifesto-valido");
            return new ResultadoRecuperacaoTotal(0L, 0L, 0L, 0, 0, 0, falhasIntegridade);
        }

        // 3. Reconstrói catálogo com deManifesto (garantindo versão seguinte > melhorVersao)
        catalog.aplicarManifestoRecuperado(melhorConteudo);
        onCatalogoReconstruido.run();
        logger.accept("MANIFESTO_ACEITE;" + melhorVersao + ";chunks=" + melhorConteudo.entradas().size());

        // 4. Publica INVENTARIO? em tpf-ctl e aplica onInventario a cada resposta
        String pedidoInv = novoPedido();
        ConcurrentMap<String, List<String>> invRecolhidos = new ConcurrentHashMap<>();
        this.coletorInventarios = invRecolhidos;
        this.pedidoInventarioAtivo = pedidoInv;
        try {
            hub.publish(Wire.TOPICO_CTL, new Wire.InventarioReqMsg(pedidoInv).encode());
            long fimInv = System.currentTimeMillis() + Math.min(2500L, Wire.ACK_TIMEOUT_MS);
            while (System.currentTimeMillis() < fimInv) {
                Set<String> ligadas = hub.getReplicasLigadas();
                if (!ligadas.isEmpty() && invRecolhidos.keySet().containsAll(ligadas)) {
                    break;
                }
                Thread.sleep(100L);
            }
        } finally {
            this.pedidoInventarioAtivo = null;
            this.coletorInventarios = null;
        }

        for (Map.Entry<String, List<String>> e : invRecolhidos.entrySet()) {
            onInventarioRecuperacao.accept(e.getKey(), e.getValue());
        }

        // 5. Obtém TODOS os chunks do catálogo com pedirChunk e reconstrói registos.log
        List<EntradaCatalogo> entradas = catalog.listar();
        entradas.sort(Comparator.comparingLong(EntradaCatalogo::getLsnDe));

        TreeMap<Long, Registo> todosRegistos = new TreeMap<>();
        int chunksOk = 0;
        int chunksFalha = 0;

        for (EntradaCatalogo e : entradas) {
            ChunkObtido obtido = pedirChunk(e.getChunkId(), falhasIntegridade, true);
            if (obtido == null) {
                chunksFalha++;
                continue;
            }
            chunksOk++;
            if (desafioStore != null) {
                try {
                    desafioStore.gerarParaChunk(e.getChunkId(), obtido.ciphertext());
                } catch (IOException ignored) {}
            }
            List<Registo> lista = Chunk.desserializar(obtido.plaintext());
            for (Registo r : lista) {
                todosRegistos.put(r.getLsn(), r);
            }
        }

        // 6. Reescreve registos.log e catalogo.txt atomicamente e retoma LSN
        StringBuilder sbLog = new StringBuilder();
        for (Registo r : todosRegistos.values()) {
            sbLog.append(r.toLogLine()).append("\n");
        }
        Wire.escreverAtomico(logFile, sbLog.toString());
        catalog.gravarAtomico();

        long lsnDe = todosRegistos.isEmpty() ? 0L : todosRegistos.firstKey();
        long lsnAte = todosRegistos.isEmpty() ? 0L : todosRegistos.lastKey();
        onLsnRecuperado.accept(lsnAte);

        logger.accept("RECUPERADO;" + lsnDe + ";" + lsnAte + ";" + todosRegistos.size());
        return new ResultadoRecuperacaoTotal(
                melhorVersao, lsnDe, lsnAte, todosRegistos.size(), chunksOk, chunksFalha, falhasIntegridade);
    }

    /**
     * Verifica SHA-256 do manifesto ANTES de decifrar com masterKey, e desserializa com Catalog.deManifesto.
     */
    private Catalog.ManifestoConteudo autenticaManifesto(ManifestoRecebido rec) {
        try {
            Wire.ManifestoMsg m = rec.msg();
            byte[] dados = Base64.getDecoder().decode(m.dadosB64());
            byte[] salt = Base64.getDecoder().decode(m.saltB64());
            byte[] nonce = Base64.getDecoder().decode(m.nonceB64());

            // 1. Verificar hash ANTES de decifrar
            if (!ChunkCrypto.verificarHash(m.chunkId(), dados)) {
                return null;
            }

            // 2. Decifrar e autenticar GCM com a masterKey
            byte[] plain = ChunkCrypto.open(m.chunkId(), m.versaoChave(), salt, nonce, dados, masterKey);
            Catalog.ManifestoConteudo conteudo = Catalog.deManifesto(plain);
            if (conteudo.versao() != m.versao()) {
                return null; // Inconsistência entre cabeçalho externo e versão autenticada
            }
            return conteudo;
        } catch (Exception e) {
            return null;
        }
    }
}
