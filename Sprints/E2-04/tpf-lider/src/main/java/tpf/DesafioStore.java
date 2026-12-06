package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.SecureRandom;
import java.util.*;

/**
 * Gere os desafios de posse pré-calculados pelo líder na selagem ({@code desafios.txt}).
 *
 * Formato de cada linha: {@code chunkId;inicio;comprimento;nonce;esperado}
 * - Pré-calcula {@link Wire#DESAFIOS_POR_CHUNK} (8) desafios por chunk sobre intervalos aleatórios
 *   de {@link Wire#DESAFIO_BYTES} (1024 B, ajustado ao tamanho real se o chunk for menor).
 * - Cada desafio é removido definitivamente ao ser usado (nunca reutilizado).
 */
public final class DesafioStore {

    public record Desafio(String chunkId, long inicio, int comprimento, String nonceB64, String esperado) {
        public String toLine() {
            return chunkId + ";" + inicio + ";" + comprimento + ";" + nonceB64 + ";" + esperado;
        }

        public static Desafio fromLine(String linha) {
            String[] p = linha.trim().split(";", -1);
            if (p.length != 5) {
                throw new IllegalArgumentException("Linha de desafio inválida: " + linha);
            }
            return new Desafio(
                    p[0].trim(),
                    Long.parseLong(p[1].trim()),
                    Integer.parseInt(p[2].trim()),
                    p[3].trim(),
                    p[4].trim()
            );
        }
    }

    private final Path ficheiro;
    private final SecureRandom rng = new SecureRandom();
    private final Map<String, Deque<Desafio>> porChunk = new LinkedHashMap<>();

    public DesafioStore(Path ficheiro) throws IOException {
        this.ficheiro = Objects.requireNonNull(ficheiro, "ficheiro");
        carregar();
    }

    public synchronized void carregar() throws IOException {
        porChunk.clear();
        if (!Files.exists(ficheiro)) {
            return;
        }
        List<String> linhas = Files.readAllLines(ficheiro, StandardCharsets.UTF_8);
        for (String linha : linhas) {
            String l = linha.trim();
            if (!l.isEmpty()) {
                Desafio d = Desafio.fromLine(l);
                porChunk.computeIfAbsent(d.chunkId(), k -> new ArrayDeque<>()).addLast(d);
            }
        }
    }

    /**
     * Pré-calcula {@link Wire#DESAFIOS_POR_CHUNK} desafios aleatórios sobre o texto cifrado do chunk
     * e persiste-os atomicamente em {@code desafios.txt}.
     */
    public synchronized void gerarParaChunk(String chunkId, byte[] ciphertext) throws IOException {
        if (ciphertext == null || ciphertext.length == 0) return;

        int comp = Math.min(Wire.DESAFIO_BYTES, ciphertext.length);
        int maxInicio = ciphertext.length - comp;

        Deque<Desafio> fila = porChunk.computeIfAbsent(chunkId, k -> new ArrayDeque<>());
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            int inicio = (maxInicio > 0) ? rng.nextInt(maxInicio + 1) : 0;
            byte[] nonce = new byte[16];
            rng.nextBytes(nonce);
            String nonceB64 = Base64.getEncoder().encodeToString(nonce);

            byte[] fatia = Arrays.copyOfRange(ciphertext, inicio, inicio + comp);
            String esperado = ChunkCrypto.sha256Hex(nonce, fatia);

            fila.addLast(new Desafio(chunkId, inicio, comp, nonceB64, esperado));
        }
        gravarAtomico();
    }

    public synchronized boolean temDesafios(String chunkId) {
        Deque<Desafio> fila = porChunk.get(chunkId);
        return fila != null && !fila.isEmpty();
    }

    public synchronized int contarDesafios(String chunkId) {
        Deque<Desafio> fila = porChunk.get(chunkId);
        return (fila == null) ? 0 : fila.size();
    }

    /**
     * Retira e elimina definitivamente um desafio ainda não usado para o chunk indicado.
     */
    public synchronized Desafio consumir(String chunkId) throws IOException {
        Deque<Desafio> fila = porChunk.get(chunkId);
        if (fila == null || fila.isEmpty()) {
            return null;
        }
        Desafio d = fila.removeFirst();
        if (fila.isEmpty()) {
            porChunk.remove(chunkId);
        }
        gravarAtomico();
        return d;
    }

    private void gravarAtomico() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (Deque<Desafio> fila : porChunk.values()) {
            for (Desafio d : fila) {
                sb.append(d.toLine()).append("\n");
            }
        }
        Wire.escreverAtomico(ficheiro, sb.toString());
    }
}
