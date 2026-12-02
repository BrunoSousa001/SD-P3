package tpf;

import java.io.File;
import java.nio.file.Path;

public final class Wire {

    // --- Constantes do Sprint E2-02 ---
    public static final int CHUNK_MAX_BYTES = Integer.getInteger("tpf.chunkMaxBytes", 65536); // 64 KB
    public static final int PAD_BYTES       = Integer.getInteger("tpf.padBytes", 4096);       // 4 KB
    public static final long SELAGEM_MS     = Long.getLong("tpf.selagemMs", 5000L);           // 5 segundos

    // --- Constantes do Sprint E2-03 (todas configuráveis via propriedades de sistema) ---
    public static final int PORTO              = Integer.getInteger("tpf.porto", 8765);
    public static final long PERIODO_HB_MS     = Long.getLong("tpf.periodoHbMs", 2000L);
    public static final long SUSPEITA_MS       = Long.getLong("tpf.suspeitaMs", 6000L);
    public static final long MORTA_MS          = Long.getLong("tpf.mortaMs", 10000L);
    public static final long TOKEN_VALIDADE_MS = Long.getLong("tpf.tokenValidadeMs", 600000L);
    public static final int R                  = Integer.getInteger("tpf.r", 3);
    public static final int W_MIN              = Integer.getInteger("tpf.wMin", 2);
    public static final long ACK_TIMEOUT_MS    = Long.getLong("tpf.ackTimeoutMs", 4000L);
    public static final int MAX_RONDAS         = Integer.getInteger("tpf.maxRondas", 3);
    public static final long MARGEM_BYTES      = Long.getLong("tpf.margemBytes", 65536L);
    public static final double ALFA            = Double.parseDouble(System.getProperty("tpf.alfa", "1.0"));
    public static final long BACKOFF_MIN_MS    = Long.getLong("tpf.backoffMinMs", 1000L);
    public static final long BACKOFF_MAX_MS    = Long.getLong("tpf.backoffMaxMs", 30000L);

    // --- Tópicos Pub/Sub ---
    public static final String TOPICO_CTL   = "tpf-ctl";
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String PREFIXO_REP  = "tpf-r-";

    private Wire() {}

    public static int maioria(int r) {
        return (r / 2) + 1;
    }

    public static int maioria() {
        return maioria(R);
    }

    public static int acksParaDuravel(int r) {
        return Math.max(W_MIN, maioria(r));
    }

    public static int acksParaDuravel() {
        return acksParaDuravel(R);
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
}
