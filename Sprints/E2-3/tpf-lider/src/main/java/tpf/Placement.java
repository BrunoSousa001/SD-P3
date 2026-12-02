package tpf;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

public final class Placement {

    public record Candidato(String id, long livre) {}

    private record Pontuado(String id, double pontuacao) {}

    private Placement() {}

    /**
     * Escolhe até count réplicas por rendezvous hashing ponderado pelo espaço livre,
     * mantendo apenas candidatos não excluídos com livre >= tamanho + MARGEM_BYTES.
     */
    public static List<String> choose(String chunkId,
                                      long tamanho,
                                      int count,
                                      Map<String, Long> vivas,
                                      Set<String> exclude) {
        return choose(chunkId, tamanho, count, vivas, exclude, Wire.ALFA);
    }

    public static List<String> choose(String chunkId,
                                      long tamanho,
                                      int count,
                                      Map<String, Long> vivas,
                                      Set<String> exclude,
                                      double alfa) {
        if (count <= 0 || vivas == null || vivas.isEmpty()) {
            return Collections.emptyList();
        }
        Set<String> excluidas = (exclude == null) ? Collections.emptySet() : exclude;
        long minimoNecessario = tamanho + Wire.MARGEM_BYTES;

        List<Pontuado> candidatos = new ArrayList<>();
        for (Map.Entry<String, Long> entry : vivas.entrySet()) {
            String replicaId = entry.getKey();
            long livre = entry.getValue() == null ? 0L : entry.getValue();

            if (excluidas.contains(replicaId)) {
                continue;
            }
            if (livre < minimoNecessario) {
                continue;
            }

            double score = pontuacao(chunkId, replicaId, livre, alfa);
            candidatos.add(new Pontuado(replicaId, score));
        }

        candidatos.sort((a, b) -> {
            int cmp = Double.compare(b.pontuacao(), a.pontuacao()); // Ordem decrescente
            return (cmp != 0) ? cmp : a.id().compareTo(b.id());
        });

        int limite = Math.min(count, candidatos.size());
        List<String> escolhidas = new ArrayList<>(limite);
        for (int i = 0; i < limite; i++) {
            escolhidas.add(candidatos.get(i).id());
        }
        return escolhidas;
    }

    public static List<String> choose(String chunkId,
                                      long tamanho,
                                      int count,
                                      Collection<Candidato> vivas,
                                      Set<String> exclude) {
        Map<String, Long> mapa = new LinkedHashMap<>();
        if (vivas != null) {
            for (Candidato c : vivas) {
                mapa.put(c.id(), c.livre());
            }
        }
        return choose(chunkId, tamanho, count, mapa, exclude, Wire.ALFA);
    }

    /**
     * Calcula a pontuação: livre^ALFA / -ln(u).
     */
    public static double pontuacao(String chunkId, String replicaId, long livre, double alfa) {
        double u = calcularU(chunkId, replicaId);
        double peso = Math.pow((double) livre, alfa);
        return peso / (-Math.log(u));
    }

    /**
     * Obtém u a partir dos primeiros 53 bits de SHA-256(chunkId + "|" + replicaId),
     * mapeados para (v + 0.5) / 2^53 em ]0, 1[.
     */
    public static double calcularU(String chunkId, String replicaId) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest((chunkId + "|" + replicaId).getBytes(StandardCharsets.UTF_8));
            long primeiros64 = ByteBuffer.wrap(hash, 0, 8).getLong();
            long v = primeiros64 >>> 11; // Primeiros 53 bits (unsigned)
            return (v + 0.5d) / (double) (1L << 53);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Utilitário para executar a Experiência 5:
     * Mede a distribuição da 1.ª escolha em 10 000 chunks para 4 réplicas (8, 2, 4 e 6 MB)
     * com alfa = 1.0, alfa = 0.0 e alfa = 2.0.
     */
    public static void main(String[] args) {
        int totalChunks = (args.length > 0) ? Integer.parseInt(args[0]) : 10000;
        long mb = 1024L * 1024L;

        Map<String, Long> vivas = new LinkedHashMap<>();
        vivas.put("r1 (8MB)", 8 * mb);
        vivas.put("r2 (2MB)", 2 * mb);
        vivas.put("r3 (4MB)", 4 * mb);
        vivas.put("r4 (6MB)", 6 * mb);

        long tamanhoChunk = 4096L;

        for (double alfa : new double[]{1.0, 0.0, 2.0}) {
            Map<String, Integer> contagens = new LinkedHashMap<>();
            for (String r : vivas.keySet()) {
                contagens.put(r, 0);
            }

            for (int i = 0; i < totalChunks; i++) {
                String chunkId = ChunkCrypto.sha256Hex(("chunk-exp5-" + i).getBytes(StandardCharsets.UTF_8));
                List<String> escolhidas = choose(chunkId, tamanhoChunk, 1, vivas, Collections.emptySet(), alfa);
                if (!escolhidas.isEmpty()) {
                    String primeira = escolhidas.get(0);
                    contagens.put(primeira, contagens.get(primeira) + 1);
                }
            }

            System.out.printf(Locale.ROOT, "=== Experiência 5 (N = %d, alfa = %.1f) ===%n", totalChunks, alfa);
            for (Map.Entry<String, Integer> e : contagens.entrySet()) {
                double pct = (100.0 * e.getValue()) / totalChunks;
                System.out.printf(Locale.ROOT, "  %-10s -> %5d vezes (%5.2f %%)%n", e.getKey(), e.getValue(), pct);
            }
            System.out.println();
        }
    }
}
