package tpf;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

/**
 * Serviço de Réplica Voluntária ({@code tpf-replica}) — Sprint E2-04.
 *
 * Guarda apenas texto cifrado (chunks e manifesto) e nunca decifra nada.
 * Suporta: STORE, FETCH (sem verificar nem corrigir), DELETE, MANIFESTO (versão superior atómica),
 * MANIFESTO?, INVENTARIO? (e envio espontâneo após ligação), POSSE? e HB com versão de manifesto.
 */
public final class ReplicaService {

    private static final String MANIFESTO_FILE = "manifesto.bin";
    private static final String QUOTA_FILE = "quota.txt";

    private final String id;
    private final URI url;
    private final long quotaBytes;
    private volatile String tokenInicial;

    private final Path pastaDados;
    private final Path ficheiroEventos;
    private final PrivateKey chavePrivada;
    private final String chavePublicaB64;

    private final HttpClient httpClient = HttpClient.newHttpClient();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private final ExecutorService worker = Executors.newSingleThreadExecutor();

    private final Object sendLock = new Object();
    private final Object hbLock = new Object();
    private final Object logLock = new Object();

    private volatile WebSocket webSocketAtual;
    private ScheduledFuture<?> tarefaHeartbeat;
    private long usados = 0L;
    private long versaoManifesto = 0L;
    private long backoffAtualMs = Wire.BACKOFF_MIN_MS;
    private volatile boolean ativo = true;
    private boolean religacaoAgendada = false;

    // Flags opcionais para simulação de falhas
    private volatile boolean simularHashErrado = Boolean.getBoolean("tpf.falhaHash");
    private volatile String simularIdErrado = System.getProperty("tpf.falhaId", null);
    private volatile boolean simularAckAntesGravar = Wire.isFalhaAckAntesGravar();

    public ReplicaService(String id, String url, long quotaBytes, String token) throws Exception {
        this(id, url, quotaBytes, token, Paths.get("dados-" + id), Paths.get("eventos-" + id + ".txt"));
    }

    public ReplicaService(String id,
                          String url,
                          long quotaBytes,
                          String token,
                          Path pastaDados,
                          Path ficheiroEventos) throws Exception {
        this.id = Objects.requireNonNull(id, "id").trim();
        this.url = URI.create(Objects.requireNonNull(url, "url").trim());
        this.quotaBytes = quotaBytes;
        this.tokenInicial = (token != null && !token.isBlank()) ? token.trim() : null;
        this.pastaDados = Objects.requireNonNull(pastaDados, "pastaDados");
        this.ficheiroEventos = Objects.requireNonNull(ficheiroEventos, "ficheiroEventos");

        Files.createDirectories(this.pastaDados);

        // Regista a quota configurada na pasta de dados (útil para análise offline pelo ArquivoCheck)
        Wire.escreverAtomico(this.pastaDados.resolve(QUOTA_FILE),
                (quotaBytes + "\n").getBytes(StandardCharsets.UTF_8));

        KeyPair kp = carregarOuGerarParChaves();
        this.chavePrivada = kp.getPrivate();
        this.chavePublicaB64 = Base64.getEncoder().encodeToString(kp.getPublic().getEncoded());

        this.usados = calcularUsadosEmDisco();
        this.versaoManifesto = carregarVersaoManifestoEmDisco();
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Uso: ReplicaService <id> <url> <quotaBytes> [token]");
            System.exit(1);
        }

        String id = args[0];
        String url = args[1];
        long quota = Long.parseLong(args[2]);
        String token = (args.length >= 4) ? args[3] : null;

        ReplicaService service = new ReplicaService(id, url, quota, token);
        service.iniciar();

        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            service.parar();
            latch.countDown();
        }));
        latch.await();
    }

    public void iniciar() {
        ativo = true;
        ligar();
    }

    public void parar() {
        ativo = false;
        pararHeartbeat();
        WebSocket ws = this.webSocketAtual;
        if (ws != null) {
            try {
                ws.sendClose(WebSocket.NORMAL_CLOSURE, "Encerrado");
            } catch (Exception ignored) {}
        }
        worker.shutdownNow();
        scheduler.shutdownNow();
    }

    public void setSimularHashErrado(boolean simularHashErrado) {
        this.simularHashErrado = simularHashErrado;
    }

    public void setSimularIdErrado(String simularIdErrado) {
        this.simularIdErrado = simularIdErrado;
    }

    public void setSimularAckAntesGravar(boolean simularAckAntesGravar) {
        this.simularAckAntesGravar = simularAckAntesGravar;
    }

    public synchronized long getUsados() {
        return usados;
    }

    public synchronized long getVersaoManifesto() {
        return versaoManifesto;
    }

    public long getQuotaBytes() {
        return quotaBytes;
    }

    public String getChavePublicaB64() {
        return chavePublicaB64;
    }

    public Path getPastaDados() {
        return pastaDados;
    }

    // =================  CHAVES ED25519 E ARMAZENAMENTO  =========

    private KeyPair carregarOuGerarParChaves() throws Exception {
        Path privPath = pastaDados.resolve("priv.key");
        Path pubPath = pastaDados.resolve("pub.key");

        KeyFactory kf = KeyFactory.getInstance("Ed25519");

        if (Files.exists(privPath) && Files.exists(pubPath)) {
            byte[] privBytes = Files.readAllBytes(privPath);
            byte[] pubBytes = Files.readAllBytes(pubPath);
            PrivateKey priv = kf.generatePrivate(new PKCS8EncodedKeySpec(privBytes));
            PublicKey pub = kf.generatePublic(new X509EncodedKeySpec(pubBytes));
            return new KeyPair(pub, priv);
        }

        KeyPairGenerator kpg = KeyPairGenerator.getInstance("Ed25519");
        KeyPair kp = kpg.generateKeyPair();

        Files.write(privPath, kp.getPrivate().getEncoded(),
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        Files.write(pubPath, kp.getPublic().getEncoded(),
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);

        Wire.restringirPermissoesDono(privPath);
        Wire.restringirPermissoesDono(pubPath);

        return kp;
    }

    private synchronized long calcularUsadosEmDisco() throws IOException {
        long soma = 0L;
        if (!Files.exists(pastaDados)) return 0L;
        try (Stream<Path> stream = Files.list(pastaDados)) {
            for (Path p : stream.toList()) {
                String nome = p.getFileName().toString();
                if (Files.isRegularFile(p) && isFicheiroChunkBin(nome)) {
                    soma += Files.size(p);
                }
            }
        }
        return soma;
    }

    private synchronized List<String> listarChunksEmDisco() {
        List<String> chunks = new ArrayList<>();
        if (!Files.exists(pastaDados)) return chunks;
        try (Stream<Path> stream = Files.list(pastaDados)) {
            for (Path p : stream.toList()) {
                String nome = p.getFileName().toString();
                if (Files.isRegularFile(p) && isFicheiroChunkBin(nome)) {
                    chunks.add(nome.substring(0, nome.length() - 4));
                }
            }
        } catch (IOException ignored) {}
        Collections.sort(chunks);
        return chunks;
    }

    private static boolean isFicheiroChunkBin(String nome) {
        return nome.endsWith(".bin") && !nome.equals(MANIFESTO_FILE);
    }

    private synchronized long carregarVersaoManifestoEmDisco() {
        Path manPath = pastaDados.resolve(MANIFESTO_FILE);
        if (!Files.exists(manPath)) return 0L;
        try {
            String conteudo = Files.readString(manPath, StandardCharsets.UTF_8).trim();
            if (conteudo.startsWith("MANIFESTO;")) {
                return Wire.ManifestoMsg.decode(conteudo).versao();
            }
        } catch (Exception ignored) {}
        return 0L;
    }

    // =================  LIGAÇÃO WEBSOCKET E PROTOCOLO  ==========

    private void ligar() {
        if (!ativo) return;
        synchronized (this) {
            religacaoAgendada = false;
        }

        try {
            httpClient.newWebSocketBuilder()
                    .buildAsync(url, new ListenerReplica())
                    .whenComplete((ws, erro) -> {
                        if (erro != null) {
                            logEvento("ERRO;falha na ligacao: " + erro.getMessage());
                            agendarReligacao();
                        } else {
                            this.webSocketAtual = ws;
                        }
                    });
        } catch (Exception e) {
            logEvento("ERRO;excecao ao ligar: " + e.getMessage());
            agendarReligacao();
        }
    }

    private final class ListenerReplica implements WebSocket.Listener {

        private final StringBuilder bufferTexto = new StringBuilder();
        private final AtomicBoolean fechada = new AtomicBoolean(false);

        @Override
        public void onOpen(WebSocket webSocket) {
            webSocketAtual = webSocket;
            String ola;
            String tok = tokenInicial;
            if (tok != null && !tok.isBlank()) {
                ola = "OLA;" + id + ";" + chavePublicaB64 + ";" + tok;
            } else {
                ola = "OLA;" + id;
            }
            worker.execute(() -> enviarTexto(webSocket, ola));
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            bufferTexto.append(data);
            if (last) {
                String mensagemCompleta = bufferTexto.toString();
                bufferTexto.setLength(0);
                worker.execute(() -> processarMensagem(webSocket, mensagemCompleta));
            }
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            tratarDesligamento(webSocket, null);
            return null;
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            tratarDesligamento(webSocket, error);
        }

        private void tratarDesligamento(WebSocket webSocket, Throwable error) {
            if (!fechada.compareAndSet(false, true)) {
                return;
            }
            if (webSocketAtual == webSocket) {
                pararHeartbeat();
            }
            if (error != null) {
                logEvento("ERRO;" + error.getMessage());
            }
            logEvento("DESLIGADO");
            agendarReligacao();
        }
    }

    private void processarMensagem(WebSocket ws, String mensagem) {
        if (mensagem == null || mensagem.isBlank()) return;

        String payload = mensagem;
        if (payload.startsWith("PUB;")) {
            String[] env = payload.split(";", 3);
            if (env.length == 3) {
                payload = env[2];
            }
        }

        if (payload.startsWith("DESAFIO;")) {
            tratarDesafio(ws, payload);
        } else if (payload.startsWith("STORE;")) {
            tratarStore(ws, payload);
        } else if (payload.startsWith("FETCH;")) {
            tratarFetch(ws, payload);
        } else if (payload.startsWith("DELETE;")) {
            tratarDelete(payload);
        } else if (payload.startsWith("MANIFESTO?;")) {
            tratarManifestoReq(ws, payload);
        } else if (payload.startsWith("MANIFESTO;")) {
            tratarManifesto(payload);
        } else if (payload.startsWith("INVENTARIO?;")) {
            tratarInventarioReq(ws, payload);
        } else if (payload.startsWith("POSSE?;")) {
            tratarPosseReq(ws, payload);
        } else {
            logEvento("ERRO;mensagem desconhecida: " + payload);
        }
    }

    private void tratarDesafio(WebSocket ws, String payload) {
        String[] partes = payload.split(";", 2);
        if (partes.length != 2) {
            logEvento("ERRO;DESAFIO invalido");
            return;
        }

        String nonceB64 = partes[1].trim();
        try {
            byte[] dadosAssinar = ("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8);
            Signature sig = Signature.getInstance("Ed25519");
            sig.initSign(chavePrivada);
            sig.update(dadosAssinar);
            String assinaturaB64 = Base64.getEncoder().encodeToString(sig.sign());

            enviarTexto(ws, "PROVA;" + id + ";" + assinaturaB64);
            enviarTexto(ws, "SUB;" + Wire.topicoReplica(id));
            enviarTexto(ws, "SUB;" + Wire.TOPICO_CTL);

            // Envio espontâneo de INVENTARIO após cada ligação autenticada
            enviarInventario(ws, "p0");

            // Inicia envio periódico de HB com a versão do manifesto guardada
            iniciarHeartbeat(ws);

            scheduler.schedule(() -> {
                if (ativo && webSocketAtual == ws && !ws.isOutputClosed() && !ws.isInputClosed()) {
                    this.tokenInicial = null;
                    synchronized (this) {
                        this.backoffAtualMs = Wire.BACKOFF_MIN_MS;
                    }
                    logEvento("LIGADO");
                }
            }, 300L, TimeUnit.MILLISECONDS);

        } catch (Exception e) {
            logEvento("ERRO;ao assinar DESAFIO: " + e.getMessage());
        }
    }

    private synchronized void tratarStore(WebSocket ws, String payload) {
        try {
            Wire.StoreMsg store = Wire.StoreMsg.decode(payload);
            String chunkId = store.chunkId();
            Path binPath = pastaDados.resolve(chunkId + ".bin");
            Path hdrPath = pastaDados.resolve(chunkId + ".hdr");

            if (Files.exists(binPath) && Files.exists(hdrPath)) {
                byte[] existente = Files.readAllBytes(binPath);
                String shaExistente = sha256Hex(existente);
                if (shaExistente.equalsIgnoreCase(chunkId)) {
                    enviarAck(ws, chunkId, shaExistente);
                    return;
                }
            }

            byte[] binBytes = Base64.getDecoder().decode(store.dadosB64());
            long tamanho = binBytes.length;
            long tamanhoAnterior = Files.exists(binPath) ? Files.size(binPath) : 0L;

            if ((usados - tamanhoAnterior) + tamanho > quotaBytes) {
                logEvento("QUOTA;" + chunkId + ";" + tamanho + ";" + usados + "/" + quotaBytes);
                return;
            }

            String sha256 = sha256Hex(binBytes);
            if (!sha256.equalsIgnoreCase(chunkId)) {
                logEvento("ERRO;hash do chunk " + chunkId + " difere do SHA-256 calculado (" + sha256 + ")");
                return;
            }

            // Falha 3 injetada: envia ACK ANTES de gravar e termina logo a seguir
            if (simularAckAntesGravar || Wire.isFalhaAckAntesGravar()) {
                logEvento("FALHA3_ACK_ANTES_GRAVAR;" + chunkId);
                enviarAck(ws, chunkId, sha256);
                if (Boolean.getBoolean("tpf.falha.ackAntesGravarHalt")) {
                    Runtime.getRuntime().halt(99);
                } else {
                    parar();
                }
                return;
            }

            String hdrLine = store.versaoChave() + ";" + store.saltB64() + ";" + store.nonceB64() + "\n";
            Wire.escreverAtomico(binPath, binBytes);
            Wire.escreverAtomico(hdrPath, hdrLine.getBytes(StandardCharsets.UTF_8));

            this.usados = calcularUsadosEmDisco();
            logEvento("STORE;" + chunkId + ";" + tamanho);

            enviarAck(ws, chunkId, sha256);

        } catch (Exception e) {
            logEvento("ERRO;ao processar STORE: " + e.getMessage());
        }
    }

    /**
     * FETCH: lê <chunkId>.bin e <chunkId>.hdr e responde DATA.
     * Se não existir, não responde. NÃO verifica nem corrige o conteúdo.
     */
    private synchronized void tratarFetch(WebSocket ws, String payload) {
        try {
            Wire.FetchMsg req = Wire.FetchMsg.decode(payload);
            Path binPath = pastaDados.resolve(req.chunkId() + ".bin");
            Path hdrPath = pastaDados.resolve(req.chunkId() + ".hdr");

            if (!Files.exists(binPath) || !Files.exists(hdrPath)) {
                return;
            }

            byte[] binBytes = Files.readAllBytes(binPath);
            String hdrLine = Files.readString(hdrPath, StandardCharsets.UTF_8).trim();
            String[] hp = hdrLine.split(";", -1);
            if (hp.length < 3) {
                return;
            }

            int versaoChave = Integer.parseInt(hp[0].trim());
            String saltB64 = hp[1].trim();
            String nonceB64 = hp[2].trim();
            String dadosB64 = Base64.getEncoder().encodeToString(binBytes);

            Wire.DataMsg data = new Wire.DataMsg(id, req.pedido(), req.chunkId(),
                    versaoChave, saltB64, nonceB64, dadosB64);
            enviarTexto(ws, "PUB;" + Wire.TOPICO_LIDER + ";" + data.encode());
        } catch (Exception e) {
            logEvento("ERRO;ao processar FETCH: " + e.getMessage());
        }
    }

    /**
     * DELETE: apaga .bin e .hdr, atualiza espaço usado e regista REMOVIDO.
     */
    private synchronized void tratarDelete(String payload) {
        try {
            Wire.DeleteMsg del = Wire.DeleteMsg.decode(payload);
            Path binPath = pastaDados.resolve(del.chunkId() + ".bin");
            Path hdrPath = pastaDados.resolve(del.chunkId() + ".hdr");

            Files.deleteIfExists(binPath);
            Files.deleteIfExists(hdrPath);
            this.usados = calcularUsadosEmDisco();
            logEvento("REMOVIDO;" + del.chunkId());
        } catch (Exception e) {
            logEvento("ERRO;ao processar DELETE: " + e.getMessage());
        }
    }

    /**
     * MANIFESTO (vindo do líder): guarda em manifesto.bin apenas se versao > guardada (atómico).
     */
    private synchronized void tratarManifesto(String payload) {
        try {
            Wire.ManifestoMsg msg = Wire.ManifestoMsg.decode(payload);
            // Recarrega versão em disco caso tenha sido substituída externamente num ensaio
            long atual = Math.max(this.versaoManifesto, carregarVersaoManifestoEmDisco());
            if (msg.versao() > atual) {
                Path manPath = pastaDados.resolve(MANIFESTO_FILE);
                Wire.escreverAtomico(manPath, (msg.encode() + "\n").getBytes(StandardCharsets.UTF_8));
                this.versaoManifesto = msg.versao();
                logEvento("MANIFESTO;" + msg.versao());
            }
        } catch (Exception e) {
            logEvento("ERRO;ao processar MANIFESTO: " + e.getMessage());
        }
    }

    /**
     * MANIFESTO?: responde com o manifesto guardado em manifesto.bin (se existir).
     */
    private synchronized void tratarManifestoReq(WebSocket ws, String payload) {
        try {
            Wire.ManifestoReqMsg.decode(payload); // Valida formato
            Path manPath = pastaDados.resolve(MANIFESTO_FILE);
            if (!Files.exists(manPath)) {
                return;
            }
            String conteudo = Files.readString(manPath, StandardCharsets.UTF_8).trim();
            if (!conteudo.isEmpty() && conteudo.startsWith("MANIFESTO;")) {
                enviarTexto(ws, "PUB;" + Wire.TOPICO_LIDER + ";" + conteudo);
            }
        } catch (Exception e) {
            logEvento("ERRO;ao processar MANIFESTO?: " + e.getMessage());
        }
    }

    private void tratarInventarioReq(WebSocket ws, String payload) {
        try {
            Wire.InventarioReqMsg req = Wire.InventarioReqMsg.decode(payload);
            enviarInventario(ws, req.pedido());
        } catch (Exception e) {
            logEvento("ERRO;ao processar INVENTARIO?: " + e.getMessage());
        }
    }

    private void enviarInventario(WebSocket ws, String pedido) {
        List<String> chunks = listarChunksEmDisco();
        Wire.InventarioMsg inv = new Wire.InventarioMsg(id, pedido, chunks.size(), chunks);
        enviarTexto(ws, "PUB;" + Wire.TOPICO_LIDER + ";" + inv.encode());
    }

    /**
     * POSSE?: lê comprimento bytes a partir de inicio do .bin e responde SHA-256(nonce || bytes).
     */
    private synchronized void tratarPosseReq(WebSocket ws, String payload) {
        try {
            Wire.PosseReqMsg req = Wire.PosseReqMsg.decode(payload);
            Path binPath = pastaDados.resolve(req.chunkId() + ".bin");
            if (!Files.exists(binPath)) {
                return;
            }

            long tamFicheiro = Files.size(binPath);
            if (req.inicio() < 0 || req.comprimento() < 0 || req.inicio() + req.comprimento() > tamFicheiro) {
                return;
            }

            byte[] lidos = new byte[req.comprimento()];
            try (RandomAccessFile raf = new RandomAccessFile(binPath.toFile(), "r")) {
                raf.seek(req.inicio());
                raf.readFully(lidos);
            }

            byte[] nonceBytes = Base64.getDecoder().decode(req.nonceB64());
            String provaHex = sha256Hex(nonceBytes, lidos);

            Wire.PosseMsg resp = new Wire.PosseMsg(id, req.pedido(), provaHex);
            enviarTexto(ws, "PUB;" + Wire.TOPICO_LIDER + ";" + resp.encode());
        } catch (Exception e) {
            logEvento("ERRO;ao processar POSSE?: " + e.getMessage());
        }
    }

    private void enviarAck(WebSocket ws, String chunkId, String sha256Real) {
        String idNoAck = (simularIdErrado != null && !simularIdErrado.isBlank()) ? simularIdErrado : id;
        String hashNoAck = simularHashErrado
                ? "0000000000000000000000000000000000000000000000000000000000000000"
                : sha256Real;

        String msgAck = "PUB;" + Wire.TOPICO_LIDER + ";ACK;" + idNoAck + ";" + chunkId + ";" + hashNoAck;
        enviarTexto(ws, msgAck);
    }

    private void iniciarHeartbeat(WebSocket ws) {
        synchronized (hbLock) {
            pararHeartbeat();
            tarefaHeartbeat = scheduler.scheduleAtFixedRate(() -> {
                if (!ativo || ws == null || ws.isOutputClosed()) return;
                try {
                    long usadosAtuais;
                    long vMan;
                    synchronized (this) {
                        usadosAtuais = this.usados;
                        vMan = this.versaoManifesto;
                    }
                    Wire.HbMsg hb = new Wire.HbMsg(id, usadosAtuais, quotaBytes, vMan, System.currentTimeMillis());
                    enviarTexto(ws, "PUB;" + Wire.TOPICO_LIDER + ";" + hb.encode());
                } catch (Exception ignored) {}
            }, 0L, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
        }
    }

    private void pararHeartbeat() {
        synchronized (hbLock) {
            if (tarefaHeartbeat != null) {
                tarefaHeartbeat.cancel(false);
                tarefaHeartbeat = null;
            }
        }
    }

    private synchronized void agendarReligacao() {
        if (!ativo || religacaoAgendada) return;
        religacaoAgendada = true;

        long espera = this.backoffAtualMs;
        this.backoffAtualMs = Math.min(Wire.BACKOFF_MAX_MS, this.backoffAtualMs * 2);

        logEvento("RELIGAR;" + espera);
        try {
            scheduler.schedule(this::ligar, espera, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ignored) {}
    }

    private void enviarTexto(WebSocket ws, String texto) {
        if (ws == null || ws.isOutputClosed()) return;
        synchronized (sendLock) {
            if (!ws.isOutputClosed()) {
                try {
                    ws.sendText(texto, true).join();
                } catch (Exception e) {
                    logEvento("ERRO;ao enviar mensagem: " + e.getMessage());
                }
            }
        }
    }

    private static String sha256Hex(byte[] dados) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(dados);
            StringBuilder sb = new StringBuilder(64);
            for (byte b : hash) sb.append(String.format("%02x", b));
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }

    private static String sha256Hex(byte[] parte1, byte[] parte2) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(parte1);
            md.update(parte2);
            byte[] hash = md.digest();
            StringBuilder sb = new StringBuilder(64);
            for (byte b : hash) sb.append(String.format("%02x", b));
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }

    private void logEvento(String evento) {
        String linha = System.currentTimeMillis() + ";" + evento + "\n";
        synchronized (logLock) {
            try {
                Files.writeString(ficheiroEventos, linha, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException ignored) {}
        }
    }
}
