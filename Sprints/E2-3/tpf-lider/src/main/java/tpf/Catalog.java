package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

public final class Catalog {

    private final Path ficheiro;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();

    public Catalog() throws IOException {
        this(Paths.get("catalogo.txt"));
    }

    public Catalog(Path ficheiro) throws IOException {
        this.ficheiro = Objects.requireNonNull(ficheiro, "ficheiro");
        carregar();
    }

    /**
     * Carrega o catálogo existente no arranque do líder.
     */
    public synchronized void carregar() throws IOException {
        entradas.clear();
        if (!Files.exists(ficheiro)) {
            return;
        }
        List<String> linhas = Files.readAllLines(ficheiro, StandardCharsets.UTF_8);
        for (String linha : linhas) {
            String l = linha.trim();
            if (!l.isEmpty()) {
                EntradaCatalogo e = EntradaCatalogo.fromCatalogLine(l);
                entradas.put(e.getChunkId(), e);
            }
        }
    }

    /**
     * Adiciona um novo chunk acabado de selar ao catálogo com estado SELADO e grava atomicamente.
     */
    public synchronized EntradaCatalogo adicionar(String chunkId, long lsnDe, long lsnAte, long tamanho) throws IOException {
        EntradaCatalogo entrada = new EntradaCatalogo(
                chunkId, lsnDe, lsnAte, tamanho, Collections.emptyList(), EntradaCatalogo.Estado.SELADO);
        entradas.put(chunkId, entrada);
        gravarAtomico();
        return entrada;
    }

    public synchronized void adicionar(EntradaCatalogo entrada) throws IOException {
        Objects.requireNonNull(entrada, "entrada");
        entradas.put(entrada.getChunkId(), entrada);
        gravarAtomico();
    }

    /**
     * Regista a confirmação (ACK válido) de uma réplica para um chunk.
     * Atualiza o estado para DURAVEL quando o número de cópias atinge W_MIN e a maioria de R.
     * Devolve true se o chunk passou de SELADO a DURAVEL nesta confirmação.
     */
    public synchronized boolean confirmar(String chunkId, String replicaId) throws IOException {
        EntradaCatalogo entrada = entradas.get(chunkId);
        if (entrada == null) {
            return false;
        }

        entrada.adicionarReplica(replicaId);
        int numCopias = entrada.getReplicas().size();

        boolean transitouParaDuravel = false;
        if (numCopias >= Wire.W_MIN && numCopias >= Wire.maioria(Wire.R)) {
            if (entrada.getEstado() == EntradaCatalogo.Estado.SELADO) {
                entrada.setEstado(EntradaCatalogo.Estado.DURAVEL);
                transitouParaDuravel = true;
            }
        }

        gravarAtomico();
        return transitouParaDuravel;
    }

    /**
     * Devolve o conjunto de réplicas com cópia confirmada para o chunkId.
     */
    public synchronized Set<String> copias(String chunkId) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        if (entrada == null) {
            return Collections.emptySet();
        }
        return entrada.getReplicas();
    }

    public synchronized EntradaCatalogo obter(String chunkId) {
        return entradas.get(chunkId);
    }

    public synchronized List<EntradaCatalogo> listar() {
        return new ArrayList<>(entradas.values());
    }

    public synchronized int contarChunksReplica(String replicaId) {
        int count = 0;
        for (EntradaCatalogo e : entradas.values()) {
            if (e.getReplicas().contains(replicaId)) {
                count++;
            }
        }
        return count;
    }

    /**
     * Reescreve catalogo.txt atomicamente (ficheiro temporário + ATOMIC_MOVE).
     */
    public synchronized void gravarAtomico() throws IOException {
        Path parent = ficheiro.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Path tmp = ficheiro.resolveSibling(ficheiro.getFileName().toString() + ".tmp");

        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) {
            sb.append(e.toCatalogLine()).append("\n");
        }

        Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);

        try {
            Files.move(tmp, ficheiro, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException ex) {
            Files.move(tmp, ficheiro, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
