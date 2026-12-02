package tpf;

import java.io.IOException;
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

public final class ReplicaService {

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
    private long backoffAtualMs = Wire.BACKOFF_MIN_MS;
    private volatile boolean ativo = true;
    private boolean religacaoAgendada = false;

    // Flags opcionais para simulação de falhas nas Experiências 8 e 9
    private volatile boolean simularHashErrado = Boolean.getBoolean("tpf.falhaHash");
    private volatile String simularIdErrado = System.getProperty("tpf.falhaId", null);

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

        // 1. Lê ou cria o par Ed25519 em dados-<id>/ (PKCS#8 e X.509 com permissões só do dono)
        KeyPair kp = carregarOuGerarParChaves();
        this.chavePrivada = kp.getPrivate();
        this.chavePublicaB64 = Base64.getEncoder().encodeToString(kp.getPublic().getEncoded());

        // 2. Calcula usados somando os .bin da pasta
        this.usados = calcularUsadosEmDisco();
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

        // Mantém o processo vivo até ser terminado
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

    public synchronized long getUsados() {
        return usados;
    }

    public long getQuotaBytes() {
        return quotaBytes;
    }

    public String getChavePublicaB64() {
        return chavePublicaB64;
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

        // Chave privada em PKCS#8 e pública em X.509 com permissões só do dono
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
                if (Files.isRegularFile(p) && p.getFileName().toString().endsWith(".bin")) {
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
                if (Files.isRegularFile(p) && nome.endsWith(".bin")) {
                    chunks.add(nome.substring(0, nome.length() - 4));
                }
            }
        } catch (IOException ignored) {}
        Collections.sort(chunks);
        return chunks;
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
                            logEvento("ERRO falha na ligacao: " + erro.getMessage());
                            agendarReligacao();
                        } else {
                            this.webSocketAtual = ws;
                        }
                    });
        } catch (Exception e) {
            logEvento("ERRO excecao ao ligar: " + e.getMessage());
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
                logEvento("ERRO " + error.getMessage());
            }
            logEvento("DESLIGADO");
            agendarReligacao();
        }
    }

    private void processarMensagem(WebSocket ws, String mensagem) {
        if (mensagem == null || mensagem.isBlank()) return;

        // Se vier embrulhada com PUB;<topico>;<conteudo>, desembrulha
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
        } else {
            logEvento("ERRO mensagem desconhecida: " + payload);
        }
    }

    private void tratarDesafio(WebSocket ws, String payload) {
        String[] partes = payload.split(";", 2);
        if (partes.length != 2) {
            logEvento("ERRO DESAFIO invalido");
            return;
        }

        String nonceB64 = partes[1].trim();
        try {
            byte[] dadosAssinar = ("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8);
            Signature sig = Signature.getInstance("Ed25519");
            sig.initSign(chavePrivada);
            sig.update(dadosAssinar);
            String assinaturaB64 = Base64.getEncoder().encodeToString(sig.sign());

            // 1. Envia PROVA
            enviarTexto(ws, "PROVA;" + id + ";" + assinaturaB64);

            // 2. Subscreve tpf-r-<id> e tpf-ctl
            enviarTexto(ws, "SUB;" + Wire.topicoReplica(id));
            enviarTexto(ws, "SUB;" + Wire.TOPICO_CTL);

            // 3. Publica INVENTARIO
            List<String> inventario = listarChunksEmDisco();
            String msgInv = "PUB;" + Wire.TOPICO_LIDER + ";INVENTARIO;" + id + ";" + String.join(",", inventario);
            enviarTexto(ws, msgInv);

            // 4. Inicia envio periódico de HB a cada PERIODO_HB_MS
            iniciarHeartbeat(ws);

            // 5. Confirma que a ligação se manteve aberta após a PROVA antes de repor backoff e limpar o token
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
            logEvento("ERRO ao assinar DESAFIO: " + e.getMessage());
        }
    }

    private synchronized void tratarStore(WebSocket ws, String payload) {
        // Formato: STORE;<chunkId>;<hdrB64>;<binB64>
        String[] partes = payload.split(";", 4);
        if (partes.length != 4) {
            logEvento("ERRO formato STORE invalido");
            return;
        }

        String chunkId = partes[1].trim();
        String hdrB64 = partes[2].trim();
        String binB64 = partes[3].trim();

        Path binPath = pastaDados.resolve(chunkId + ".bin");
        Path hdrPath = pastaDados.resolve(chunkId + ".hdr");

        try {
            // 5. Um STORE de um chunk que já existe responde com ACK sem reescrever
            if (Files.exists(binPath) && Files.exists(hdrPath)) {
                byte[] existente = Files.readAllBytes(binPath);
                String shaExistente = sha256Hex(existente);
                if (shaExistente.equalsIgnoreCase(chunkId)) {
                    enviarAck(ws, chunkId, shaExistente);
                    return;
                }
            }

            byte[] hdrBytes = Base64.getDecoder().decode(hdrB64);
            byte[] binBytes = Base64.getDecoder().decode(binB64);
            long tamanho = binBytes.length;

            // 1. Se usados + tamanho > quota, recusa e regista QUOTA
            if (usados + tamanho > quotaBytes) {
                logEvento("QUOTA " + chunkId + " " + tamanho + " (" + usados + "/" + quotaBytes + ")");
                return;
            }

            // 2. Calcula SHA-256 do .bin. Se for diferente de chunkId, recusa.
            String sha256 = sha256Hex(binBytes);
            if (!sha256.equalsIgnoreCase(chunkId)) {
                logEvento("ERRO hash do chunk " + chunkId + " nao coincide com SHA-256 calculado (" + sha256 + ")");
                return;
            }

            // 3. Escreve <chunkId>.bin e <chunkId>.hdr (ficheiro temporário + ATOMIC_MOVE) e atualiza usados
            Path binTmp = pastaDados.resolve(chunkId + ".bin.tmp");
            Path hdrTmp = pastaDados.resolve(chunkId + ".hdr.tmp");

            Files.write(binTmp, binBytes,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
            Files.write(hdrTmp, hdrBytes,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);

            moverAtomico(binTmp, binPath);
            moverAtomico(hdrTmp, hdrPath);

            this.usados += tamanho;
            logEvento("STORE " + chunkId + " " + tamanho);

            // 4. Só depois publica PUB;tpf-lider;ACK;<id>;<chunkId>;<sha256>
            enviarAck(ws, chunkId, sha256);

        } catch (Exception e) {
            logEvento("ERRO ao processar STORE de " + chunkId + ": " + e.getMessage());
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
                    long usadosAtuais = getUsados();
                    String hb = "PUB;" + Wire.TOPICO_LIDER + ";HB;" + id + ";" + usadosAtuais + ";" + quotaBytes;
                    enviarTexto(ws, hb);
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

        logEvento("RELIGAR " + espera);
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
                    logEvento("ERRO ao enviar mensagem: " + e.getMessage());
                }
            }
        }
    }

    private static void moverAtomico(Path origem, Path destino) throws IOException {
        try {
            Files.move(origem, destino, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException ex) {
            Files.move(origem, destino, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static String sha256Hex(byte[] dados) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(dados);
            StringBuilder sb = new StringBuilder(64);
            for (byte b : hash) {
                sb.append(String.format("%02x", b));
            }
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
