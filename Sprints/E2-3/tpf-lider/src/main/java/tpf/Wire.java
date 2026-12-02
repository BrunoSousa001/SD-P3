package tpf;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.SecureRandom;

public final class Wire {

    // --- Constantes do Sprint E2-02 ---
    public static final int CHUNK_MAX_BYTES = Integer.getInteger("tpf.chunkMaxBytes", 65536); // 64 KB
    public static final int PAD_BYTES       = Integer.getInteger("tpf.padBytes", 4096);       // 4 KB
    public static final long SELAGEM_MS     = Long.getLong("tpf.selagemMs", 5000L);           // 5 segundos

    public static final String MASTER_KEY_FILE = "master.key";
    public static final int KEY_SIZE_BYTES     = 32; // 256 bits

    // --- Constantes do Sprint E2-03 (todas configuráveis via propriedades de sistema) ---
    public static final int PORTO             = Integer.getInteger("tpf.porto", 8765);
    public static final long PERIODO_HB_MS    = Long.getLong("tpf.periodoHbMs", 2000L);
    public static final long SUSPEITA_MS      = Long.getLong("tpf.suspeitaMs", 6000L);     // 3 heartbeats em falta
    public static final long MORTA_MS         = Long.getLong("tpf.mortaMs", 10000L);       // 5 heartbeats em falta
    public static final long TOKEN_VALIDADE_MS = Long.getLong("tpf.tokenValidadeMs", 600000L); // 10 min
    public static final int R                 = Integer.getInteger("tpf.r", 3);
    public static final int W_MIN             = Integer.getInteger("tpf.wMin", 2);
    public static final long ACK_TIMEOUT_MS   = Long.getLong("tpf.ackTimeoutMs", 4000L);
    public static final int MAX_RONDAS        = Integer.getInteger("tpf.maxRondas", 3);
    public static final long MARGEM_BYTES     = Long.getLong("tpf.margemBytes", 65536L);
    public static final double ALFA           = Double.parseDouble(System.getProperty("tpf.alfa", "1.0"));
    public static final long BACKOFF_MIN_MS   = Long.getLong("tpf.backoffMinMs", 1000L);
    public static final long BACKOFF_MAX_MS   = Long.getLong("tpf.backoffMaxMs", 30000L);

    // --- Tópicos Pub/Sub ---
    public static final String TOPICO_CTL   = "tpf-ctl";
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String PREFIXO_REP  = "tpf-r-";

    private Wire() {}

    /**
     * Calcula a maioria estrita a partir de R: floor(R / 2) + 1.
     */
    public static int maioria(int r) {
        return (r / 2) + 1;
    }

    public static int maioria() {
        return maioria(R);
    }

    /**
     * Número de ACKs válidos necessários para um chunk passar a DURAVEL: max(W_MIN, floor(R/2)+1).
     */
    public static int acksParaDuravel(int r) {
        return Math.max(W_MIN, maioria(r));
    }

    public static int acksParaDuravel() {
        return acksParaDuravel(R);
    }

    public static String topicoReplica(String id) {
        return PREFIXO_REP + id;
    }

    /**
     * Carrega a master.key do disco. Se não existir, gera uma chave nova de 32 bytes.
     * Recusa o arranque se o ficheiro existir mas não tiver exatamente 32 bytes.
     */
    public static byte[] carregarOuGerarMasterKey() throws IOException {
        Path path = Paths.get(MASTER_KEY_FILE);

        if (Files.exists(path)) {
            byte[] key = Files.readAllBytes(path);
            if (key.length != KEY_SIZE_BYTES) {
                throw new IllegalStateException("master.key inválida: tem " + key.length
                        + " bytes, mas são exigidos exatamente " + KEY_SIZE_BYTES + " bytes!");
            }
            return key;
        }

        byte[] key = new byte[KEY_SIZE_BYTES];
        new SecureRandom().nextBytes(key);
        Files.write(path, key);

        restringirPermissoesDono(path);

        System.out.println("Nova master.key gerada com sucesso (32 bytes).");
        return key;
    }

    /**
     * Restringe as permissões de leitura e escrita de um ficheiro apenas ao dono.
     */
    public static void restringirPermissoesDono(Path path) {
        File f = path.toFile();
        f.setReadable(false, false);
        f.setReadable(true, true);
        f.setWritable(false, false);
        f.setWritable(true, true);
    }
}
