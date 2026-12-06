package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Reconciliador periódico do líder ({@code Reconciler}).
 *
 * Corre {@link #ronda()} a cada {@link Wire#RECONCILIACAO_MS} num {@link ScheduledExecutorService} próprio,
 * executando por ordem:
 * 1. {@link #repararSubreplicados()} — repõe cópias abaixo de R (prioridade para menos cópias) via selados/ ou FETCH;
 * 2. {@link #removerExcesso()} — envia DELETE às réplicas com menos espaço livre até restarem R;
 * 3. {@link #desafiarPosse()} — envia 1 desafio POSSE? não usado a uma réplica/chunk aleatórios;
 * 4. {@link #publicarManifesto()} — cifra e publica o manifesto a todas as réplicas vivas.
 *
 * Concorrência: nunca segura locks do {@link Catalog} ou {@link ReplicaRegistry} durante
 * operações de rede (FETCH, STORE, POSSE?, DELETE, MANIFESTO).
 */
public final class Reconciler {

    @FunctionalInterface
    public interface EnvioReparacaoCallback {
        void registarEnvioReparacao(String chunkId, String destino, long tamanho);
    }

    private final byte[] masterKey;
    private final Catalog catalog;
    private final ReplicaRegistry replicaRegistry;
    private final PubSubHub hub;
    private final Recovery recovery;
    private final DesafioStore desafioStore;
    private final Path seladosDir;
    private final Consumer<String> logger;
    private final EnvioReparacaoCallback envioReparacaoCallback;

    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "tpf-reconciler");
        t.setDaemon(true);
        return t;
    });

    private final AtomicBoolean rondaEmExecucao = new AtomicBoolean(false);
    private final AtomicLong seqPosse = new AtomicLong(1L);
    private final ConcurrentMap<String, CompletableFuture<Wire.PosseMsg>> pendentesPosse = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Set<String>> reparacoesAtivasPorChunk = new ConcurrentHashMap<>();
    private final AtomicInteger reparacoesEmCurso = new AtomicInteger(0);
    private final Random random = new Random();

    private volatile long ultimoManifestoMs = 0L;
    private volatile boolean ativo = false;

    public Reconciler(byte[] masterKey,
                      Catalog catalog,
                      ReplicaRegistry replicaRegistry,
                      PubSubHub hub,
                      Recovery recovery,
                      DesafioStore desafioStore,
                      Path seladosDir,
                      Consumer<String> logger,
                      EnvioReparacaoCallback envioReparacaoCallback) {
        this.masterKey = Objects.requireNonNull(masterKey, "masterKey");
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.replicaRegistry = Objects.requireNonNull(replicaRegistry, "replicaRegistry");
        this.hub = Objects.requireNonNull(hub, "hub");
        this.recovery = Objects.requireNonNull(recovery, "recovery");
        this.desafioStore = Objects.requireNonNull(desafioStore, "desafioStore");
        this.seladosDir = Objects.requireNonNull(seladosDir, "seladosDir");
        this.logger = (logger != null) ? logger : (s -> {});
        this.envioReparacaoCallback = envioReparacaoCallback;
    }

    public void iniciar() {
        ativo = true;
        executor.scheduleWithFixedDelay(() -> {
            if (!ativo) return;
            try {
                ronda();
            } catch (Exception e) {
                logger.accept("ERRO;reconciler;" + e.getMessage());
            }
        }, Wire.RECONCILIACAO_MS, Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    public void parar() {
        ativo = false;
        executor.shutdownNow();
    }

    public int getReparacoesEmCurso() {
        return reparacoesEmCurso.get();
    }

    /** Notificado pelo LeaderBot quando um ACK de reparação chega ou o timeout expira. */
    public void marcarReparacaoConcluida(String chunkId, String destino) {
        Set<String> set = reparacoesAtivasPorChunk.get(chunkId);
        if (set != null && set.remove(destino)) {
            reparacoesEmCurso.updateAndGet(v -> Math.max(0, v - 1));
        }
    }

    /** Recebe resposta POSSE vinda do hub (tpf-lider). Descarta respostas atrasadas. */
    public void onPosse(String idAutenticado, Wire.PosseMsg msg) {
        if (!msg.replica().equals(idAutenticado)) {
            logger.accept("ERRO;POSSE-id-divergente;" + idAutenticado + ";" + msg.replica());
            return;
        }
        CompletableFuture<Wire.PosseMsg> fut = pendentesPosse.get(msg.pedido());
        if (fut != null) {
            fut.complete(msg);
        }
    }

    /**
     * Executa uma ronda completa de manutenção:
     * 1. Atualiza estados de heartbeat
     * 2. Reparar subreplicados
     * 3. Remover excesso
     * 4. Desafiar posse (1 desafio aleatório)
     * 5. Publicar manifesto (se mudou ou passou MANIFESTO_MS)
     */
    public void ronda() {
        if (!rondaEmExecucao.compareAndSet(false, true)) {
            return;
        }
        try {
            replicaRegistry.atualizarEstados(System.currentTimeMillis());
            repararSubreplicados();
            removerExcesso();
            desafiarPosse();
            publicarManifesto();
        } finally {
            rondaEmExecucao.set(false);
        }
    }

    // =================  1. REPARAR SUBREPLICADOS  =================

    private record ItemSubreplicado(EntradaCatalogo entrada, int copiasAtivas) {}

    public void repararSubreplicados() {
        int rAlvo = Wire.getR();
        List<EntradaCatalogo> snapshot = catalog.listar();

        PriorityQueue<ItemSubreplicado> fila = new PriorityQueue<>(
                Comparator.comparingInt(ItemSubreplicado::copiasAtivas)
                        .thenComparingLong(it -> it.entrada().getLsnDe()));

        for (EntradaCatalogo e : snapshot) {
            Set<String> ativas = catalog.copiasNaoMortas(e.getChunkId(), replicaRegistry);
            int emVoo = contarReparacoesAtivas(e.getChunkId());
            int efetivas = ativas.size() + emVoo;
            if (efetivas < rAlvo) {
                logger.accept("SUBREPLICADO;" + e.getChunkId() + ";" + ativas.size() + "/" + rAlvo);
                fila.add(new ItemSubreplicado(e, ativas.size()));
            }
        }

        int reparados = 0;
        while (!fila.isEmpty() && reparados < Wire.REPARACOES_POR_RONDA) {
            ItemSubreplicado item = fila.poll();
            EntradaCatalogo e = item.entrada();
            String chunkId = e.getChunkId();

            Set<String> ativasAgora = catalog.copiasNaoMortas(chunkId, replicaRegistry);
            Set<String> emVooSet = reparacoesAtivasPorChunk.computeIfAbsent(chunkId, k -> ConcurrentHashMap.newKeySet());
            int faltam = rAlvo - (ativasAgora.size() + emVooSet.size());
            if (faltam <= 0) {
                continue;
            }

            Set<String> excluir = new LinkedHashSet<>(e.getReplicas());
            excluir.addAll(emVooSet);

            List<String> destinos = replicaRegistry.reserveAndChoose(chunkId, e.getTamanho(), faltam, excluir);
            if (destinos.isEmpty()) {
                continue;
            }

            // Obtém os bytes de selados/ ou, se não estiverem, por FETCH a uma réplica viva (com verificação de hash)
            DadosChunkEnvio dados = obterBytesParaReparacao(chunkId);
            if (dados == null) {
                // Não foi possível obter os bytes; liberta reservas
                for (String dest : destinos) {
                    replicaRegistry.libertar(dest, e.getTamanho());
                }
                logger.accept("ERRO;reparacao-sem-fonte;" + chunkId);
                continue;
            }

            String msgStore = new Wire.StoreMsg(
                    chunkId,
                    dados.versaoChave(),
                    dados.saltB64(),
                    dados.nonceB64(),
                    dados.tamanho(),
                    dados.dadosB64()
            ).encode();

            for (String destino : destinos) {
                if (emVooSet.add(destino)) {
                    reparacoesEmCurso.incrementAndGet();
                }
                if (envioReparacaoCallback != null) {
                    envioReparacaoCallback.registarEnvioReparacao(chunkId, destino, e.getTamanho());
                }
                hub.publish(Wire.topicoReplica(destino), msgStore);
                logger.accept("REPARACAO;" + chunkId + ";" + dados.origem() + ";" + destino);
            }
            reparados++;
        }
    }

    private record DadosChunkEnvio(String origem, int versaoChave, String saltB64, String nonceB64,
                                   long tamanho, String dadosB64) {}

    private DadosChunkEnvio obterBytesParaReparacao(String chunkId) {
        // 1. Tenta selados/<chunkId>.bin e .hdr no disco do líder
        Path binPath = seladosDir.resolve(chunkId + ".bin");
        Path hdrPath = seladosDir.resolve(chunkId + ".hdr");
        if (Files.exists(binPath) && Files.exists(hdrPath)) {
            try {
                byte[] bin = Files.readAllBytes(binPath);
                if (ChunkCrypto.verificarHash(chunkId, bin)) {
                    String hdr = Files.readString(hdrPath, StandardCharsets.UTF_8).trim();
                    String[] hp = hdr.split(";", -1);
                    if (hp.length >= 3) {
                        return new DadosChunkEnvio(
                                "L",
                                Integer.parseInt(hp[0].trim()),
                                hp[1].trim(),
                                hp[2].trim(),
                                bin.length,
                                Base64.getEncoder().encodeToString(bin)
                        );
                    }
                }
            } catch (Exception ignored) {}
        }

        // 2. Fallback: FETCH a uma réplica viva (pedirChunkParaReparacao verifica SHA-256 antes de devolver)
        Recovery.ChunkObtido obtido = recovery.pedirChunkParaReparacao(chunkId);
        if (obtido == null) {
            return null;
        }
        return new DadosChunkEnvio(
                obtido.replicaOrigem(),
                obtido.versaoChave(),
                obtido.saltB64(),
                obtido.nonceB64(),
                obtido.ciphertext().length,
                Base64.getEncoder().encodeToString(obtido.ciphertext())
        );
    }

    private int contarReparacoesAtivas(String chunkId) {
        Set<String> set = reparacoesAtivasPorChunk.get(chunkId);
        return (set == null) ? 0 : set.size();
    }

    // =================  2. REMOVER EXCESSO  =================

    public void removerExcesso() {
        int rAlvo = Wire.getR();
        List<EntradaCatalogo> snapshot = catalog.listar();

        for (EntradaCatalogo e : snapshot) {
            String chunkId = e.getChunkId();
            Set<String> copiasAtivas = catalog.copiasNaoMortas(chunkId, replicaRegistry);
            if (copiasAtivas.size() <= rAlvo) {
                continue;
            }

            int excesso = copiasAtivas.size() - rAlvo;
            logger.accept("EXCESSO;" + chunkId + ";" + copiasAtivas.size() + "/" + rAlvo);

            // Ordena pelas réplicas com MENOS espaço livre primeiro
            List<String> ordenadas = new ArrayList<>(copiasAtivas);
            ordenadas.sort(Comparator.comparingLong(replicaRegistry::getEspacoLivre)
                    .thenComparing(Comparator.naturalOrder()));

            for (int i = 0; i < excesso && i < ordenadas.size(); i++) {
                String rep = ordenadas.get(i);
                hub.publish(Wire.topicoReplica(rep), new Wire.DeleteMsg(chunkId).encode());
                replicaRegistry.registarRemocao(rep, e.getTamanho());
                try {
                    catalog.removerReplica(chunkId, rep);
                } catch (IOException ex) {
                    logger.accept("ERRO;removerExcesso-catalogo;" + chunkId + ";" + ex.getMessage());
                }
                logger.accept("REMOVIDO;" + chunkId + ";" + rep);
            }
        }
    }

    // =================  3. DESAFIAR POSSE  =================

    public void desafiarPosse() {
        List<EntradaCatalogo> snapshot = catalog.listar();
        List<String[]> candidatos = new ArrayList<>();

        for (EntradaCatalogo e : snapshot) {
            if (!desafioStore.temDesafios(e.getChunkId())) continue;
            for (String rep : e.getReplicas()) {
                if (replicaRegistry.getEstado(rep) == HeartbeatMonitor.Estado.VIVA) {
                    candidatos.add(new String[]{e.getChunkId(), rep});
                }
            }
        }

        if (candidatos.isEmpty()) {
            return;
        }

        String[] escolhido = candidatos.get(random.nextInt(candidatos.size()));
        String chunkId = escolhido[0];
        String replica = escolhido[1];

        DesafioStore.Desafio desafio;
        try {
            desafio = desafioStore.consumir(chunkId);
        } catch (IOException ex) {
            logger.accept("ERRO;consumir-desafio;" + chunkId + ";" + ex.getMessage());
            return;
        }
        if (desafio == null) {
            return;
        }

        String pedido = "posse-" + seqPosse.getAndIncrement();
        CompletableFuture<Wire.PosseMsg> future = new CompletableFuture<>();
        pendentesPosse.put(pedido, future);

        try {
            String req = new Wire.PosseReqMsg(
                    pedido, chunkId, desafio.inicio(), desafio.comprimento(), desafio.nonceB64()).encode();
            hub.publish(Wire.topicoReplica(replica), req);

            Wire.PosseMsg resp;
            try {
                resp = future.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException te) {
                tratarFalhaPosse(chunkId, replica, "timeout");
                return;
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException ee) {
                tratarFalhaPosse(chunkId, replica, "erro");
                return;
            }

            if (!resp.provaHex().equalsIgnoreCase(desafio.esperado())) {
                tratarFalhaPosse(chunkId, replica, "hash-invalido");
            }
        } finally {
            pendentesPosse.remove(pedido);
        }
    }

    private void tratarFalhaPosse(String chunkId, String replica, String motivo) {
        logger.accept("POSSE_FALHOU;" + chunkId + ";" + replica + ";" + motivo);
        try {
            catalog.removerReplica(chunkId, replica);
        } catch (IOException ex) {
            logger.accept("ERRO;posse-remover-catalogo;" + chunkId + ";" + ex.getMessage());
        }
    }

    // =================  4. PUBLICAR MANIFESTO  =================

    public void publicarManifesto() {
        long agora = System.currentTimeMillis();
        boolean mudou = catalog.foiAlterado();
        boolean periodoExpirado = (ultimoManifestoMs == 0L) || (agora - ultimoManifestoMs >= Wire.MANIFESTO_MS);

        if (!mudou && !periodoExpirado) {
            return;
        }
        if (catalog.listar().isEmpty() && !mudou) {
            return;
        }

        List<String> vivas = replicaRegistry.getReplicasVivas();
        if (vivas.isEmpty()) {
            return;
        }

        try {
            Catalog.ManifestoSnapshot snap = catalog.prepararNovoManifesto();
            ChunkCrypto.Sealed sealed = ChunkCrypto.cifrar(snap.plaintextComPadding(), masterKey);

            String msg = new Wire.ManifestoMsg(
                    snap.versao(),
                    sealed.chunkId(),
                    sealed.keyVersion(),
                    sealed.saltB64(),
                    sealed.nonceB64(),
                    sealed.dadosB64()
            ).encode();

            for (String rep : vivas) {
                hub.publish(Wire.topicoReplica(rep), msg);
            }
            ultimoManifestoMs = agora;
            logger.accept("MANIFESTO;" + snap.versao());
        } catch (Exception ex) {
            logger.accept("ERRO;publicar-manifesto;" + ex.getMessage());
        }
    }

    // =================  ANTI-ENTROPIA: INVENTARIO  =================

    /**
     * Processa um INVENTARIO recebido de uma réplica:
     * - Regista REGRESSO se a réplica estava MORTA.
     * - Acrescenta ao catálogo cópias de chunks conhecidos ainda não registadas.
     * - Envia DELETE imediato para chunks que o catálogo não conhece.
     */
    public void onInventario(String replica, List<String> chunkIds) {
        boolean regressou = replicaRegistry.verificarEConsumirRegresso(replica);
        if (regressou) {
            logger.accept("REGRESSO;" + replica);
        }

        replicaRegistry.onInventario(replica, chunkIds);

        Set<String> presentes = new HashSet<>();
        if (chunkIds != null) {
            for (String chunkId : chunkIds) {
                if (chunkId == null || chunkId.isBlank()) continue;
                String cid = chunkId.trim();
                presentes.add(cid);
                if (catalog.existeChunk(cid)) {
                    if (!catalog.copias(cid).contains(replica)) {
                        try {
                            catalog.adicionarReplica(cid, replica);
                        } catch (IOException ex) {
                            logger.accept("ERRO;onInventario-adicionar;" + cid + ";" + ex.getMessage());
                        }
                    }
                } else {
                    // Chunk que o catálogo não conhece -> DELETE imediato
                    hub.publish(Wire.topicoReplica(replica), new Wire.DeleteMsg(cid).encode());
                    logger.accept("REMOVIDO;" + cid + ";" + replica);
                }
            }
        }

        // Anti-entropia reversa: se o catálogo indicava esta réplica num chunk que já não está no inventário
        // (ex.: apagamento silencioso em disco), remove a entrada do catálogo para o Reconciler repor
        for (EntradaCatalogo e : catalog.listar()) {
            String cid = e.getChunkId();
            if (e.getReplicas().contains(replica) && !presentes.contains(cid)) {
                Set<String> emVoo = reparacoesAtivasPorChunk.get(cid);
                if (emVoo == null || !emVoo.contains(replica)) {
                    try {
                        catalog.removerReplica(cid, replica);
                        logger.accept("INVENTARIO_FALTA;" + cid + ";" + replica);
                    } catch (IOException ex) {
                        logger.accept("ERRO;onInventario-remover;" + cid + ";" + ex.getMessage());
                    }
                }
            }
        }
    }
}
