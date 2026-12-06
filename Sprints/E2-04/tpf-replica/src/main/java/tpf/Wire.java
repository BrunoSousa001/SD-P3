package tpf;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/**
 * Constantes configuráveis do protocolo (-Dtpf.*) e codificação/descodificação
 * de todas as mensagens partilhadas pelo serviço de réplica (E2-04).
 */
public final class Wire {

    // --- Constantes do Sprint E2-02 ---
    public static final int CHUNK_MAX_BYTES = lerInt("tpf.chunkMax", "tpf.chunkMaxBytes", 65536);
    public static final int PAD_BYTES       = lerInt("tpf.pad", "tpf.padBytes", 4096);
    public static final long SELAGEM_MS     = lerLong("tpf.selagem", "tpf.selagemMs", 5000L);

    // --- Constantes do Sprint E2-03 ---
    public static final int PORTO              = Integer.getInteger("tpf.porto", 8765);
    public static final long PERIODO_HB_MS     = lerLong("tpf.periodo", "tpf.periodoHbMs", 2000L);
    public static final long SUSPEITA_MS       = lerLong("tpf.suspeita", "tpf.suspeitaMs", 3L * PERIODO_HB_MS);
    public static final long MORTA_MS          = lerLong("tpf.morta", "tpf.mortaMs", 30000L);
    public static final long TOKEN_VALIDADE_MS = Long.getLong("tpf.tokenValidadeMs", 600000L);
    public static final int R                  = Integer.getInteger("tpf.r", 3);
    public static final int W_MIN              = lerInt("tpf.w", "tpf.wMin", 2);
    public static final long ACK_TIMEOUT_MS    = lerLong("tpf.ackTimeout", "tpf.ackTimeoutMs", 4000L);
    public static final int MAX_RONDAS         = Integer.getInteger("tpf.maxRondas", 3);
    public static final long MARGEM_BYTES      = lerLong("tpf.margem", "tpf.margemBytes", 65536L);
    public static final double ALFA            = Double.parseDouble(System.getProperty("tpf.alfa", "1.0"));
    public static final long BACKOFF_MIN_MS    = Long.getLong("tpf.backoffMinMs", 1000L);
    public static final long BACKOFF_MAX_MS    = Long.getLong("tpf.backoffMaxMs", 30000L);

    // --- Constantes do Sprint E2-04 ---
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

    public static boolean isFalhaAckAntesGravar() {
        return Boolean.getBoolean("tpf.falha.ackAntesGravar");
    }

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

    public static String topicoReplica(String id) {
        return PREFIXO_REP + id;
    }

    public static void restringirPermissoesDono(Path path) {
        File f = path.toFile();
        f.setReadable(false, false);
        f.setReadable(true, true);
        f.setWritable(false, false);
        f.setWritable(true, true);
    }

    public static void escreverAtomico(Path destino, byte[] dados) throws IOException {
        Path abs = destino.toAbsolutePath();
        Path parent = abs.getParent();
        if (parent != null) Files.createDirectories(parent);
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
            return new DataMsg(p[1].trim(), p[2].trim(), p[3].trim(),
                    Integer.parseInt(p[4].trim()), p[5].trim(), p[6].trim(), p[7].trim());
        }
    }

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
            return new ManifestoMsg(Long.parseLong(p[1].trim()), p[2].trim(),
                    Integer.parseInt(p[3].trim()), p[4].trim(), p[5].trim(), p[6].trim());
        }
    }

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
            List<String> chunks = new ArrayList<>();
            if (p.length == 5 && !p[4].isBlank()) {
                for (String c : p[4].split(",")) {
                    if (!c.isBlank()) chunks.add(c.trim());
                }
            }
            return new InventarioMsg(p[1].trim(), p[2].trim(), Integer.parseInt(p[3].trim()), chunks);
        }
    }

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
            return new PosseReqMsg(p[1].trim(), p[2].trim(),
                    Long.parseLong(p[3].trim()), Integer.parseInt(p[4].trim()), p[5].trim());
        }
    }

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
                return new StoreMsg(p[1].trim(), Integer.parseInt(p[2].trim()),
                        p[3].trim(), p[4].trim(), Long.parseLong(p[5].trim()), p[6].trim());
            }
            if (p.length == 4 && "STORE".equals(p[0])) {
                String hdr = new String(Base64.getDecoder().decode(p[2].trim()), StandardCharsets.UTF_8).trim();
                String[] hp = hdr.split(";", -1);
                byte[] bin = Base64.getDecoder().decode(p[3].trim());
                return new StoreMsg(p[1].trim(), Integer.parseInt(hp[0].trim()),
                        hp[1].trim(), hp[2].trim(), bin.length, p[3].trim());
            }
            throw new IllegalArgumentException("STORE invalido: " + msg);
        }
    }

    public record HbMsg(String replica, long usados, long quota, long versaoManifesto, long tsEnvio) {
        public String encode() {
            return "HB;" + replica + ";" + usados + ";" + quota + ";" + versaoManifesto + ";" + tsEnvio;
        }
    }
}
