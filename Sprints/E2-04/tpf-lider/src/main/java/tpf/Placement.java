package tpf;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

/**
 * Algoritmo puro e determinístico de colocação de chunks nas réplicas,
 * baseado em Rendezvous Hashing (HRW) ponderado pelo espaço livre.
 *
 * Não altera estado nem reservas — essa responsabilidade pertence a {@link ReplicaRegistry#reserveAndChoose}.
 */
public final class Placement {

    /** Par auxiliar (id da réplica, espaço livre em bytes) para a sobrecarga com Collection. */
    public record Candidato(String id, long livre) {}

    /** Par interno usado para ordenar candidatos por pontuação. */
    private record Pontuado(String id, double pontuacao) {}

    private Placement() {}

    /**
     * Escolhe até {@code count} réplicas usando o valor por defeito de {@link Wire#ALFA}.
     */
    public static List<String> choose(String chunkId,
                                      long tamanho,
                                      int count,
                                      Map<String, Long> vivas,
                                      Set<String> exclude) {
        return choose(chunkId, tamanho, count, vivas, exclude, Wire.ALFA);
    }

    /**
     * Seleciona até {@code count} réplicas elegíveis ordenadas por pontuação decrescente:
     * 1. Ignora réplicas presentes em {@code exclude} (ex.: já tentadas em rondas anteriores).
     * 2. Exige {@code livre >= tamanho + MARGEM_BYTES} para deixar folga de segurança.
     * 3. Calcula {@code livre^alfa / -ln(u)} e devolve o top {@code count}.
     */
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

        // 1. Filtra candidatas válidas e calcula a pontuação ponderada de cada uma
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

        // 2. Ordena por pontuação decrescente; em caso de empate exato, desempata pelo ID para manter determinismo
        candidatos.sort((a, b) -> {
            int cmp = Double.compare(b.pontuacao(), a.pontuacao()); // Ordem decrescente
            return (cmp != 0) ? cmp : a.id().compareTo(b.id());
        });

        // 3. Devolve até count réplicas (pode devolver menos se não houver candidatas suficientes)
        int limite = Math.min(count, candidatos.size());
        List<String> escolhidas = new ArrayList<>(limite);
        for (int i = 0; i < limite; i++) {
            escolhidas.add(candidatos.get(i).id());
        }
        return escolhidas;
    }

    /** Sobrecarga conveniente que aceita uma coleção de {@link Candidato}. */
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
     * Calcula a pontuação de uma réplica para um chunk: {@code livre^alfa / -ln(u)}.
     * Como u está em ]0, 1[, -ln(u) é sempre positivo e segue uma distribuição exponencial,
     * pelo que a probabilidade de uma réplica ganhar é proporcional a {@code livre^alfa}.
     */
    public static double pontuacao(String chunkId, String replicaId, long livre, double alfa) {
        double u = calcularU(chunkId, replicaId);
        double peso = Math.pow((double) livre, alfa);
        return peso / (-Math.log(u));
    }

    /**
     * Obtém um valor uniforme determinístico u em ]0, 1[ a partir dos primeiros 53 bits
     * de SHA-256(chunkId + "|" + replicaId), mapeados para (v + 0.5) / 2^53.
     * O deslocamento +0.5 garante que u nunca é exatamente 0 nem 1 (evitando ln(0) ou divisão por 0).
     */
    public static double calcularU(String chunkId, String replicaId) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest((chunkId + "|" + replicaId).getBytes(StandardCharsets.UTF_8));
            long primeiros64 = ByteBuffer.wrap(hash, 0, 8).getLong();
            long v = primeiros64 >>> 11; // Deslocamento sem sinal para ficar com os 53 bits mais significativos (precisão de double)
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
