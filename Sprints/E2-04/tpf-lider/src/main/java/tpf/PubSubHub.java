package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Servidor WebSocket Pub/Sub do líder.
 *
 * Em E2-04 valida também no próprio hub que todas as respostas em {@code tpf-lider}
 * cujo protocolo inclui o campo {@code <replica>} ({@code HB}, {@code ACK}, {@code DATA},
 * {@code INVENTARIO}, {@code POSSE}) coincidem estritamente com a identidade autenticada
 * da ligação WebSocket, impedindo spoofing.
 */
public class PubSubHub extends WebSocketServer {

    public enum EstadoLigacao {
        NOVA,
        DESAFIADA,
        AUTENTICADA
    }

    private static final class Sessao {
        EstadoLigacao estado = EstadoLigacao.NOVA;
        String replicaId;
        String chavePublicaB64;
        String tokenPendente;
        String nonceB64;
        boolean primeiroRegisto;
    }

    public final ConcurrentMap<String, Set<WebSocket>> subscricoes = new ConcurrentHashMap<>();
    public final ConcurrentMap<String, Long> tokens = new ConcurrentHashMap<>();

    private final ConcurrentMap<WebSocket, Sessao> sessoes = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, WebSocket> ligacoesPorReplica = new ConcurrentHashMap<>();
    private final Map<String, String> replicasRegistadas = new LinkedHashMap<>();

    private final Path replicasFile;
    private final SecureRandom random = new SecureRandom();
    private final BiConsumer<String, String> entregaLider;
    private final Consumer<String> logger;
    private final Consumer<String> onReplicaRegistada;

    public PubSubHub(int porto,
                     BiConsumer<String, String> entregaLider,
                     Consumer<String> logger) throws IOException {
        this(porto, Paths.get("replicas.txt"), entregaLider, logger, null);
    }

    public PubSubHub(int porto,
                     BiConsumer<String, String> entregaLider,
                     Consumer<String> logger,
                     Consumer<String> onReplicaRegistada) throws IOException {
        this(porto, Paths.get("replicas.txt"), entregaLider, logger, onReplicaRegistada);
    }

    public PubSubHub(int porto,
                     Path replicasFile,
                     BiConsumer<String, String> entregaLider,
                     Consumer<String> logger) throws IOException {
        this(porto, replicasFile, entregaLider, logger, null);
    }

    public PubSubHub(int porto,
                     Path replicasFile,
                     BiConsumer<String, String> entregaLider,
                     Consumer<String> logger,
                     Consumer<String> onReplicaRegistada) throws IOException {
        super(new InetSocketAddress(porto));
        setReuseAddr(true);
        this.replicasFile = Objects.requireNonNull(replicasFile, "replicasFile");
        this.entregaLider = (entregaLider != null) ? entregaLider : ((id, msg) -> {});
        this.logger = (logger != null) ? logger : (e -> {});
        this.onReplicaRegistada = (onReplicaRegistada != null) ? onReplicaRegistada : (id -> {});
        carregarReplicasRegistadas();
    }

    private synchronized void carregarReplicasRegistadas() throws IOException {
        replicasRegistadas.clear();
        if (!Files.exists(replicasFile)) {
            return;
        }
        List<String> linhas = Files.readAllLines(replicasFile, StandardCharsets.UTF_8);
        for (String linha : linhas) {
            String l = linha.trim();
            if (l.isEmpty()) continue;
            String[] partes = l.split(";", 2);
            if (partes.length == 2) {
                replicasRegistadas.put(partes[0].trim(), partes[1].trim());
            }
        }
    }

    public synchronized Set<String> getReplicasRegistadas() {
        return Collections.unmodifiableSet(new LinkedHashSet<>(replicasRegistadas.keySet()));
    }

    public Set<String> getReplicasLigadas() {
        Set<String> ligadas = new LinkedHashSet<>();
        for (Map.Entry<String, WebSocket> e : ligacoesPorReplica.entrySet()) {
            if (e.getValue() != null && e.getValue().isOpen()) {
                ligadas.add(e.getKey());
            }
        }
        return ligadas;
    }

    public int contarSubscritores(String topico) {
        Set<WebSocket> set = subscricoes.get(topico);
        if (set == null) return 0;
        int n = 0;
        for (WebSocket ws : set) {
            if (ws != null && ws.isOpen()) n++;
        }
        return n;
    }

    public String gerarToken() {
        byte[] bytes = new byte[16];
        random.nextBytes(bytes);
        StringBuilder sb = new StringBuilder(32);
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        String token = sb.toString();
        tokens.put(token, System.currentTimeMillis());
        return token;
    }

    public void publish(String topico, String mensagem) {
        Set<WebSocket> destinatarios = subscricoes.get(topico);
        if (destinatarios == null || destinatarios.isEmpty()) {
            return;
        }
        for (WebSocket ws : destinatarios) {
            if (ws != null && ws.isOpen()) {
                try {
                    ws.send(mensagem);
                } catch (Exception ignored) {}
            }
        }
    }

    @Override
    public void onOpen(WebSocket conn, ClientHandshake handshake) {
        sessoes.put(conn, new Sessao());
    }

    @Override
    public void onMessage(WebSocket conn, String message) {
        Sessao sessao = sessoes.get(conn);
        if (sessao == null) {
            desligarComErro(conn, "ERRO;sessao inexistente");
            return;
        }

        if (message == null || message.isBlank()) {
            desligarComErro(conn, "ERRO;mensagem vazia");
            return;
        }

        if (message.startsWith("OLA;")) {
            tratarOla(conn, sessao, message);
        } else if (message.startsWith("PROVA;")) {
            tratarProva(conn, sessao, message);
        } else if (message.startsWith("SUB;")) {
            tratarSub(conn, sessao, message);
        } else if (message.startsWith("PUB;")) {
            tratarPub(conn, sessao, message);
        } else {
            desligarComErro(conn, "ERRO;comando desconhecido: " + message);
        }
    }

    private void tratarOla(WebSocket conn, Sessao sessao, String message) {
        if (sessao.estado != EstadoLigacao.NOVA) {
            desligarComErro(conn, "ERRO;segundo OLA fora de ordem");
            return;
        }

        String[] partes = message.split(";", -1);

        if (partes.length == 4) {
            String id = partes[1].trim();
            String chavePublicaB64 = partes[2].trim();
            String token = partes[3].trim();

            if (id.isEmpty() || chavePublicaB64.isEmpty() || token.isEmpty()) {
                desligarComErro(conn, "ERRO;OLA de 1.o registo com campos vazios");
                return;
            }

            synchronized (this) {
                String chaveExistente = replicasRegistadas.get(id);
                if (chaveExistente != null && !chaveExistente.equals(chavePublicaB64)) {
                    desligarComErro(conn, "ERRO;OLA com id ja registado e chave diferente: " + id);
                    return;
                }
            }

            if (!validarFormatoChavePublica(chavePublicaB64)) {
                desligarComErro(conn, "ERRO;chave publica Ed25519 invalida para " + id);
                return;
            }

            Long criadoEm = tokens.get(token);
            long agora = System.currentTimeMillis();
            if (criadoEm == null) {
                desligarComErro(conn, "ERRO;token inexistente ou ja utilizado para " + id);
                return;
            }
            if (agora - criadoEm > Wire.TOKEN_VALIDADE_MS) {
                tokens.remove(token);
                desligarComErro(conn, "ERRO;token expirado para " + id);
                return;
            }

            String nonceB64 = gerarNonceB64();
            sessao.replicaId = id;
            sessao.chavePublicaB64 = chavePublicaB64;
            sessao.tokenPendente = token;
            sessao.nonceB64 = nonceB64;
            sessao.primeiroRegisto = true;
            sessao.estado = EstadoLigacao.DESAFIADA;

            conn.send("DESAFIO;" + nonceB64);

        } else if (partes.length == 2) {
            String id = partes[1].trim();
            if (id.isEmpty()) {
                desligarComErro(conn, "ERRO;OLA sem id");
                return;
            }

            String chaveGuardada;
            synchronized (this) {
                chaveGuardada = replicasRegistadas.get(id);
            }
            if (chaveGuardada == null) {
                desligarComErro(conn, "ERRO;replica nao registada: " + id);
                return;
            }

            String nonceB64 = gerarNonceB64();
            sessao.replicaId = id;
            sessao.chavePublicaB64 = chaveGuardada;
            sessao.tokenPendente = null;
            sessao.nonceB64 = nonceB64;
            sessao.primeiroRegisto = false;
            sessao.estado = EstadoLigacao.DESAFIADA;

            conn.send("DESAFIO;" + nonceB64);

        } else {
            desligarComErro(conn, "ERRO;formato OLA invalido");
        }
    }

    private void tratarProva(WebSocket conn, Sessao sessao, String message) {
        if (sessao.estado != EstadoLigacao.DESAFIADA || sessao.nonceB64 == null) {
            desligarComErro(conn, "ERRO;PROVA sem desafio ativo");
            return;
        }

        String nonceB64 = sessao.nonceB64;
        sessao.nonceB64 = null;

        String[] partes = message.split(";", -1);
        if (partes.length != 3) {
            desligarComErro(conn, "ERRO;formato PROVA invalido");
            return;
        }

        String idProva = partes[1].trim();
        String assinaturaB64 = partes[2].trim();

        if (!idProva.equals(sessao.replicaId)) {
            desligarComErro(conn, "ERRO;PROVA com id divergente do OLA: " + idProva + " != " + sessao.replicaId);
            return;
        }

        if (!verificarProva(idProva, nonceB64, assinaturaB64, sessao.chavePublicaB64)) {
            desligarComErro(conn, "ERRO;PROVA criptografica invalida para " + idProva);
            return;
        }

        boolean notificouNovoRegisto = false;
        synchronized (this) {
            if (sessao.primeiroRegisto) {
                String chaveExistente = replicasRegistadas.get(idProva);
                if (chaveExistente != null && !chaveExistente.equals(sessao.chavePublicaB64)) {
                    desligarComErro(conn, "ERRO;id registado concorrentemente com outra chave: " + idProva);
                    return;
                }

                Long criadoEm = tokens.remove(sessao.tokenPendente);
                long agora = System.currentTimeMillis();
                if (criadoEm == null || (agora - criadoEm > Wire.TOKEN_VALIDADE_MS)) {
                    desligarComErro(conn, "ERRO;token ja consumido ou expirado no momento da PROVA: " + idProva);
                    return;
                }

                replicasRegistadas.put(idProva, sessao.chavePublicaB64);
                try {
                    gravarReplicasAtomico();
                } catch (IOException e) {
                    desligarComErro(conn, "ERRO;ao gravar replicas.txt: " + e.getMessage());
                    return;
                }
                notificouNovoRegisto = true;
            } else {
                if (!replicasRegistadas.containsKey(idProva)) {
                    desligarComErro(conn, "ERRO;replica revogada durante autenticacao: " + idProva);
                    return;
                }
            }

            sessao.estado = EstadoLigacao.AUTENTICADA;
            sessao.tokenPendente = null;

            WebSocket antiga = ligacoesPorReplica.put(idProva, conn);
            if (antiga != null && antiga != conn && antiga.isOpen()) {
                limparSubscricoes(antiga);
                antiga.close(1000, "Substituida por nova ligacao autenticada");
            }
        }

        if (notificouNovoRegisto) {
            onReplicaRegistada.accept(idProva);
        }
    }

    private void tratarSub(WebSocket conn, Sessao sessao, String message) {
        if (sessao.estado != EstadoLigacao.AUTENTICADA) {
            desligarComErro(conn, "ERRO;SUB antes de PROVA valida");
            return;
        }

        String[] partes = message.split(";", 2);
        if (partes.length != 2) {
            desligarComErro(conn, "ERRO;formato SUB invalido");
            return;
        }

        String topico = partes[1].trim();
        String topicoProprio = Wire.topicoReplica(sessao.replicaId);

        if (!topico.equals(topicoProprio) && !topico.equals(Wire.TOPICO_CTL)) {
            desligarComErro(conn, "ERRO;subscricao nao autorizada por " + sessao.replicaId + " ao topico " + topico);
            return;
        }

        subscricoes.computeIfAbsent(topico, k -> ConcurrentHashMap.newKeySet()).add(conn);
    }

    private void tratarPub(WebSocket conn, Sessao sessao, String message) {
        if (sessao.estado != EstadoLigacao.AUTENTICADA) {
            desligarComErro(conn, "ERRO;PUB antes de PROVA valida");
            return;
        }

        String[] partes = message.split(";", 3);
        if (partes.length < 3) {
            desligarComErro(conn, "ERRO;formato PUB invalido");
            return;
        }

        String topico = partes[1].trim();
        String payload = partes[2];

        if (!topico.equals(Wire.TOPICO_LIDER)) {
            desligarComErro(conn, "ERRO;publicacao nao autorizada por " + sessao.replicaId + " no topico " + topico);
            return;
        }

        // Validação no hub: toda mensagem com campo <replica> tem de coincidir com sessao.replicaId
        if (temCampoReplica(payload)) {
            String[] campos = payload.split(";", 3);
            if (campos.length < 2 || !campos[1].trim().equals(sessao.replicaId)) {
                String declarado = (campos.length >= 2) ? campos[1].trim() : "";
                logger.accept("ERRO;identidade-divergente-hub;ligacao=" + sessao.replicaId + ";msg=" + declarado);
                return;
            }
        }

        entregaLider.accept(sessao.replicaId, payload);
    }

    private static boolean temCampoReplica(String payload) {
        return payload.startsWith("HB;")
                || payload.startsWith("ACK;")
                || payload.startsWith("DATA;")
                || payload.startsWith("INVENTARIO;")
                || payload.startsWith("POSSE;");
    }

    public boolean verificarProva(String id, String nonceB64, String assinaturaB64, String chavePublicaB64) {
        try {
            byte[] pubBytes = Base64.getDecoder().decode(chavePublicaB64);
            byte[] sigBytes = Base64.getDecoder().decode(assinaturaB64);
            byte[] dados = ("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8);

            KeyFactory kf = KeyFactory.getInstance("Ed25519");
            PublicKey publicKey = kf.generatePublic(new X509EncodedKeySpec(pubBytes));

            Signature verifier = Signature.getInstance("Ed25519");
            verifier.initVerify(publicKey);
            verifier.update(dados);
            return verifier.verify(sigBytes);
        } catch (Exception e) {
            return false;
        }
    }

    private boolean validarFormatoChavePublica(String chavePublicaB64) {
        try {
            byte[] pubBytes = Base64.getDecoder().decode(chavePublicaB64);
            KeyFactory kf = KeyFactory.getInstance("Ed25519");
            kf.generatePublic(new X509EncodedKeySpec(pubBytes));
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private String gerarNonceB64() {
        byte[] nonce = new byte[32];
        random.nextBytes(nonce);
        return Base64.getEncoder().encodeToString(nonce);
    }

    public synchronized boolean removerReplica(String id) throws IOException {
        boolean existia = (replicasRegistadas.remove(id) != null);
        gravarReplicasAtomico();

        WebSocket conn = ligacoesPorReplica.remove(id);
        if (conn != null) {
            limparSubscricoes(conn);
            sessoes.remove(conn);
            if (conn.isOpen()) {
                conn.close(1000, "Replica removida pelo administrador");
            }
        }
        return existia;
    }

    private synchronized void gravarReplicasAtomico() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> entry : replicasRegistadas.entrySet()) {
            sb.append(entry.getKey()).append(";").append(entry.getValue()).append("\n");
        }
        Wire.escreverAtomico(replicasFile, sb.toString());
    }

    private void desligarComErro(WebSocket conn, String motivo) {
        logger.accept(motivo);
        limparSubscricoes(conn);
        Sessao s = sessoes.remove(conn);
        if (s != null && s.replicaId != null) {
            ligacoesPorReplica.remove(s.replicaId, conn);
        }
        if (conn != null && conn.isOpen()) {
            conn.close(1008, "ERRO");
        }
    }

    private void limparSubscricoes(WebSocket conn) {
        if (conn == null) return;
        for (Set<WebSocket> conjunto : subscricoes.values()) {
            conjunto.remove(conn);
        }
    }

    @Override
    public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        limparSubscricoes(conn);
        Sessao s = sessoes.remove(conn);
        if (s != null && s.replicaId != null) {
            ligacoesPorReplica.remove(s.replicaId, conn);
        }
    }

    @Override
    public void onError(WebSocket conn, Exception ex) {
        logger.accept("ERRO;WebSocket: " + (ex != null ? ex.getMessage() : "desconhecido"));
        if (conn != null) {
            limparSubscricoes(conn);
        }
    }

    @Override
    public void onStart() {
        System.out.println("PubSubHub WebSocket ativo no porto " + getPort());
    }
}
