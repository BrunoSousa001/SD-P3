package tpf;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.SecureRandom;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Constantes configuráveis do protocolo (-Dtpf.*), tópicos Pub/Sub,
 * utilitários de escrita atómica, gestão da master.key e codificação/descodificação
 * de todas as mensagens do protocolo (Sprints E2-02, E2-03 e E2-04).
 */
public final class Wire {

    // --- Constantes do Sprint E2-02 (selagem e cifra local de chunks) ---
    public static final int CHUNK_MAX_BYTES = lerInt("tpf.chunkMax", "tpf.chunkMaxBytes", 65536);
    public static final int PAD_BYTES       = lerInt("tpf.pad", "tpf.padBytes", 4096);
    public static final long SELAGEM_MS     = lerLong("tpf.selagem", "tpf.selagemMs", 5000L);

    public static final String MASTER_KEY_FILE = "master.key";
    public static final int KEY_SIZE_BYTES     = 32;

    // --- Constantes do Sprint E2-03 ---
    public static final int PORTO              = Integer.getInteger("tpf.porto", 8765);
    public static final long PERIODO_HB_MS     = lerLong("tpf.periodo", "tpf.periodoHbMs", 2000L);
    public static final long SUSPEITA_MS       = lerLong("tpf.suspeita", "tpf.suspeitaMs", 3L * PERIODO_HB_MS);
    public static final long MORTA_MS          = lerLong("tpf.morta", "tpf.mortaMs", 30000L);
    public static final long TOKEN_VALIDADE_MS = Long.getLong("tpf.tokenValidadeMs", 600000L);
    private static final AtomicInteger R_ATUAL = new AtomicInteger(Integer.getInteger("tpf.r", 3));
    public static final int W_MIN              = lerInt("tpf.w", "tpf.wMin", 2);
    public static final long ACK_TIMEOUT_MS    = lerLong("tpf.ackTimeout", "tpf.ackTimeoutMs", 4000L);
    public static final int MAX_RONDAS         = Integer.getInteger("tpf.maxRondas", 3);
    public static final long MARGEM_BYTES      = lerLong("tpf.margem", "tpf.margemBytes", 65536L);
    public static final double ALFA            = Double.parseDouble(System.getProperty("tpf.alfa", "1.0"));
    public static final long BACKOFF_MIN_MS    = Long.getLong("tpf.backoffMinMs", 1000L);
    public static final long BACKOFF_MAX_MS    = Long.getLong("tpf.backoffMaxMs", 30000L);

    // --- Constantes novas do Sprint E2-04 ---
    public static final long RECONCILIACAO_MS    = Long.getLong("tpf.reconciliacao", 5000L);
    public static final long MANIFESTO_MS        = Long.getLong("tpf.manifesto", 30000L);
    public static final long ESPERA_MANIFESTO_MS = Long.getLong("tpf.esperaManifesto", 10000L);
    public static final int REPARACOES_POR_RONDA = Integer.getInteger("tpf.reparacoes", 20);
    public static final int DESAFIOS_POR_CHUNK   = 8;
    public static final int DESAFIO_BYTES        = 1024;

    // --- Tópicos Pub/Sub ---
    public static final String TOPICO_CTL   = "tpf-ctl";
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String PREFIXO_REP  = "tpf-r-";

    private Wire() {}

    // --- Propriedades dinâmicas (R configurável em execução + 6 falhas injetadas) ---

    public static int getR() {
        return R_ATUAL.get();
    }

    public static void setR(int novoR) {
        if (novoR < 1) {
            throw new IllegalArgumentException("R deve ser >= 1");
        }
        R_ATUAL.set(novoR);
    }

    /** Falha 1: desativa a reserva de espaço em voo (reservados sempre 0). */
    public static boolean isFalhaSemReserva() {
        return Boolean.getBoolean("tpf.falha.semReserva");
    }

    /** Falha 2: calcula chunkId sobre o texto em claro em vez do texto cifrado. */
    public static boolean isFalhaIdClaro() {
        return Boolean.getBoolean("tpf.falha.idClaro");
    }

    /** Falha 3: réplica envia ACK antes de gravar e falha de seguida. */
    public static boolean isFalhaAckAntesGravar() {
        return Boolean.getBoolean("tpf.falha.ackAntesGravar");
    }

    /** Falha 4: reconciliador conta apenas réplicas VIVA (ignora SUSPEITA). */
    public static boolean isFalhaSoViva() {
        return Boolean.getBoolean("tpf.falha.soViva");
    }

    /** Falha 5: recuperarTudo aceita o primeiro manifesto recebido. */
    public static boolean isFalhaPrimeiroManifesto() {
        return Boolean.getBoolean("tpf.falha.primeiroManifesto");
    }

    /** Falha 6: nonce fixo a zero (12 bytes) em todos os chunks. */
    public static boolean isFalhaNonceZero() {
        return Boolean.getBoolean("tpf.falha.nonceZero");
    }

    // --- Helpers de propriedades ---

    private static int lerInt(String prop1, String prop2, int defeito) {
        String v = System.getProperty(prop1);
        if (v == null || v.isBlank()) v = System.getProperty(prop2);
        return (v != null && !v.isBlank()) ? Integer.parseInt(v.trim()) : defeito;
    }

    private static long lerLong(String prop1, String prop2, long defeito) {
        String v = System.getProperty(prop1);
        if (v == null || v.isBlank()) v = System.getProperty(prop2);
        return (v != null && !v.isBlank()) ? Long.parseLong(v.trim()) : defeito;
    }

    public static int maioria(int r) {
        return (r / 2) + 1;
    }

    public static int maioria() {
        return maioria(getR());
    }

    public static int acksParaDuravel(int r) {
        return Math.max(W_MIN, maioria(r));
    }

    public static int acksParaDuravel() {
        return acksParaDuravel(getR());
    }

    public static String topicoReplica(String id) {
        return PREFIXO_REP + id;
    }

    // --- Gestão da master.key e escrita atómica ---

    public static byte[] carregarOuGerarMasterKey() throws IOException {
        return carregarOuGerarMasterKey(Paths.get(MASTER_KEY_FILE));
    }

    public static byte[] carregarOuGerarMasterKey(Path path) throws IOException {
        if (Files.exists(path)) {
            byte[] key = Files.readAllBytes(path);
            if (key.length != KEY_SIZE_BYTES) {
                throw new IllegalStateException("master.key inválida: tem " + key.length
                        + " bytes, mas são exigidos exatamente " + KEY_SIZE_BYTES + " bytes!");
            }
            return key;
        }

        Path parent = path.toAbsolutePath().getParent();
        if (parent != null) Files.createDirectories(parent);

        byte[] key = new byte[KEY_SIZE_BYTES];
        new SecureRandom().nextBytes(key);
        escreverAtomico(path, key);
        restringirPermissoesDono(path);

        System.out.println("Nova master.key gerada com sucesso (32 bytes).");
        return key;
    }

    public static void restringirPermissoesDono(Path path) {
        File f = path.toFile();
        f.setReadable(false, false);
        f.setReadable(true, true);
        f.setWritable(false, false);
        f.setWritable(true, true);
    }

    public static void escreverAtomico(Path destino, String conteudo) throws IOException {
        escreverAtomico(destino, conteudo.getBytes(StandardCharsets.UTF_8));
    }

    public static void escreverAtomico(Path destino, byte[] dados) throws IOException {
        Path abs = destino.toAbsolutePath();
        Path parent = abs.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Path tmp = abs.resolveSibling(abs.getFileName().toString() + "." + Thread.currentThread().getId() + ".tmp");
        Files.write(tmp, dados, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        moverAtomico(tmp, abs);
    }

    public static void moverAtomico(Path origem, Path destino) throws IOException {
        IOException ultimoErro = null;
        for (int tentativa = 0; tentativa < 5; tentativa++) {
            try {
                Files.move(origem, destino, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                return;
            } catch (AtomicMoveNotSupportedException ex) {
                Files.move(origem, destino, StandardCopyOption.REPLACE_EXISTING);
                return;
            } catch (FileSystemException ex) {
                ultimoErro = ex;
                try {
                    Thread.sleep(25L * (tentativa + 1));
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw ex;
                }
            }
        }
        try {
            Files.move(origem, destino, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException ex) {
            if (ultimoErro != null) ex.addSuppressed(ultimoErro);
            throw ex;
        }
    }

    // =================  MENSAGENS DO PROTOCOLO (E2-04)  =================

    /** FETCH;<pedido>;<chunkId> (líder -> tpf-r-<id>) */
    public record FetchMsg(String pedido, String chunkId) {
        public String encode() {
            return "FETCH;" + pedido + ";" + chunkId;
        }

        public static FetchMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 3 || !"FETCH".equals(p[0])) {
                throw new IllegalArgumentException("FETCH invalido: " + msg);
            }
            return new FetchMsg(p[1].trim(), p[2].trim());
        }
    }

    /** DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados> (réplica -> tpf-lider) */
    public record DataMsg(String replica,
                          String pedido,
                          String chunkId,
                          int versaoChave,
                          String saltB64,
                          String nonceB64,
                          String dadosB64) {
        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";"
                    + versaoChave + ";" + saltB64 + ";" + nonceB64 + ";" + dadosB64;
        }

        public static DataMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 8 || !"DATA".equals(p[0])) {
                throw new IllegalArgumentException("DATA invalido: " + msg);
            }
            return new DataMsg(
                    p[1].trim(),
                    p[2].trim(),
                    p[3].trim(),
                    Integer.parseInt(p[4].trim()),
                    p[5].trim(),
                    p[6].trim(),
                    p[7].trim()
            );
        }
    }

    /** DELETE;<chunkId> (líder -> tpf-r-<id>) */
    public record DeleteMsg(String chunkId) {
        public String encode() {
            return "DELETE;" + chunkId;
        }

        public static DeleteMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 2 || !"DELETE".equals(p[0])) {
                throw new IllegalArgumentException("DELETE invalido: " + msg);
            }
            return new DeleteMsg(p[1].trim());
        }
    }

    /** MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados> (líder -> tpf-r-<id> | réplica -> tpf-lider) */
    public record ManifestoMsg(long versao,
                               String chunkId,
                               int versaoChave,
                               String saltB64,
                               String nonceB64,
                               String dadosB64) {
        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave
                    + ";" + saltB64 + ";" + nonceB64 + ";" + dadosB64;
        }

        public static ManifestoMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 7 || !"MANIFESTO".equals(p[0])) {
                throw new IllegalArgumentException("MANIFESTO invalido: " + msg);
            }
            return new ManifestoMsg(
                    Long.parseLong(p[1].trim()),
                    p[2].trim(),
                    Integer.parseInt(p[3].trim()),
                    p[4].trim(),
                    p[5].trim(),
                    p[6].trim()
            );
        }
    }

    /** MANIFESTO?;<pedido> (líder -> tpf-ctl) */
    public record ManifestoReqMsg(String pedido) {
        public String encode() {
            return "MANIFESTO?;" + pedido;
        }

        public static ManifestoReqMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 2 || !"MANIFESTO?".equals(p[0])) {
                throw new IllegalArgumentException("MANIFESTO? invalido: " + msg);
            }
            return new ManifestoReqMsg(p[1].trim());
        }
    }

    /** INVENTARIO?;<pedido> (líder -> tpf-r-<id> | tpf-ctl) */
    public record InventarioReqMsg(String pedido) {
        public String encode() {
            return "INVENTARIO?;" + pedido;
        }

        public static InventarioReqMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 2 || !"INVENTARIO?".equals(p[0])) {
                throw new IllegalArgumentException("INVENTARIO? invalido: " + msg);
            }
            return new InventarioReqMsg(p[1].trim());
        }
    }

    /** INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,... (réplica -> tpf-lider) */
    public record InventarioMsg(String replica, String pedido, int n, List<String> chunkIds) {
        public String encode() {
            String lista = (chunkIds == null || chunkIds.isEmpty()) ? "" : String.join(",", chunkIds);
            return "INVENTARIO;" + replica + ";" + pedido + ";" + n + ";" + lista;
        }

        public static InventarioMsg decode(String msg) {
            String[] p = msg.split(";", 5);
            if (p.length < 4 || !"INVENTARIO".equals(p[0])) {
                throw new IllegalArgumentException("INVENTARIO invalido: " + msg);
            }
            String rep = p[1].trim();
            String ped = p[2].trim();
            int n = Integer.parseInt(p[3].trim());
            List<String> chunks = new ArrayList<>();
            if (p.length == 5 && !p[4].isBlank()) {
                for (String c : p[4].split(",")) {
                    if (!c.isBlank()) chunks.add(c.trim());
                }
            }
            return new InventarioMsg(rep, ped, n, chunks);
        }
    }

    /** POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce> (líder -> tpf-r-<id>) */
    public record PosseReqMsg(String pedido,
                              String chunkId,
                              long inicio,
                              int comprimento,
                              String nonceB64) {
        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + nonceB64;
        }

        public static PosseReqMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 6 || !"POSSE?".equals(p[0])) {
                throw new IllegalArgumentException("POSSE? invalido: " + msg);
            }
            return new PosseReqMsg(
                    p[1].trim(),
                    p[2].trim(),
                    Long.parseLong(p[3].trim()),
                    Integer.parseInt(p[4].trim()),
                    p[5].trim()
            );
        }
    }

    /** POSSE;<replica>;<pedido>;<sha256(nonce || bytes)> (réplica -> tpf-lider) */
    public record PosseMsg(String replica, String pedido, String provaHex) {
        public String encode() {
            return "POSSE;" + replica + ";" + pedido + ";" + provaHex;
        }

        public static PosseMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 4 || !"POSSE".equals(p[0])) {
                throw new IllegalArgumentException("POSSE invalido: " + msg);
            }
            return new PosseMsg(p[1].trim(), p[2].trim(), p[3].trim());
        }
    }

    /** STORE;<chunkId>;<versaoChave>;<salt>;<nonce>;<tamanho>;<dados> (líder -> tpf-r-<id>) */
    public record StoreMsg(String chunkId,
                           int versaoChave,
                           String saltB64,
                           String nonceB64,
                           long tamanho,
                           String dadosB64) {
        public String encode() {
            return "STORE;" + chunkId + ";" + versaoChave + ";" + saltB64 + ";"
                    + nonceB64 + ";" + tamanho + ";" + dadosB64;
        }

        public static StoreMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length == 7 && "STORE".equals(p[0])) {
                return new StoreMsg(
                        p[1].trim(),
                        Integer.parseInt(p[2].trim()),
                        p[3].trim(),
                        p[4].trim(),
                        Long.parseLong(p[5].trim()),
                        p[6].trim()
                );
            }
            if (p.length == 4 && "STORE".equals(p[0])) {
                // Retrocompatibilidade com formato E2-03: STORE;<chunkId>;<hdrB64>;<binB64>
                String hdr = new String(Base64.getDecoder().decode(p[2].trim()), StandardCharsets.UTF_8).trim();
                String[] hp = hdr.split(";", -1);
                byte[] bin = Base64.getDecoder().decode(p[3].trim());
                return new StoreMsg(
                        p[1].trim(),
                        Integer.parseInt(hp[0].trim()),
                        hp[1].trim(),
                        hp[2].trim(),
                        bin.length,
                        p[3].trim()
                );
            }
            throw new IllegalArgumentException("STORE invalido: " + msg);
        }
    }

    /** HB;<replica>;<usados>;<quota>;<versaoManifesto>;<tsEnvio> */
    public record HbMsg(String replica, long usados, long quota, long versaoManifesto, long tsEnvio) {
        public String encode() {
            return "HB;" + replica + ";" + usados + ";" + quota + ";" + versaoManifesto + ";" + tsEnvio;
        }

        public static HbMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (!"HB".equals(p[0]) || (p.length != 4 && p.length != 5 && p.length != 6)) {
                throw new IllegalArgumentException("HB invalido: " + msg);
            }
            String rep = p[1].trim();
            long usados = Long.parseLong(p[2].trim());
            long quota = Long.parseLong(p[3].trim());
            long vMan = (p.length >= 5) ? Long.parseLong(p[4].trim()) : 0L;
            long ts = (p.length >= 6) ? Long.parseLong(p[5].trim()) : System.currentTimeMillis();
            return new HbMsg(rep, usados, quota, vMan, ts);
        }
    }
}
