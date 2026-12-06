package tpf;

import java.util.*;

/**
 * Representa uma entrada do catálogo ({@code catalogo.txt}) correspondente a um chunk selado.
 */
public final class EntradaCatalogo {

    public enum Estado {
        SELADO,
        DURAVEL
    }

    private final String chunkId;
    private final long lsnDe;
    private final long lsnAte;
    private final long tamanho;
    private final Set<String> replicas;
    private Estado estado;

    public EntradaCatalogo(String chunkId,
                           long lsnDe,
                           long lsnAte,
                           long tamanho,
                           Collection<String> replicas,
                           Estado estado) {
        this.chunkId = Objects.requireNonNull(chunkId, "chunkId");
        this.lsnDe = lsnDe;
        this.lsnAte = lsnAte;
        this.tamanho = tamanho;
        this.replicas = new LinkedHashSet<>();
        if (replicas != null) {
            for (String r : replicas) {
                if (r != null && !r.isBlank()) {
                    this.replicas.add(r.trim());
                }
            }
        }
        this.estado = (estado != null) ? estado : Estado.SELADO;
    }

    public String getChunkId() { return chunkId; }
    public long getLsnDe()     { return lsnDe; }
    public long getLsnAte()    { return lsnAte; }
    public long getTamanho()   { return tamanho; }

    public Set<String> getReplicas() {
        return Collections.unmodifiableSet(new LinkedHashSet<>(replicas));
    }

    public boolean adicionarReplica(String replicaId) {
        if (replicaId == null || replicaId.isBlank()) return false;
        return replicas.add(replicaId.trim());
    }

    public boolean removerReplica(String replicaId) {
        if (replicaId == null || replicaId.isBlank()) return false;
        return replicas.remove(replicaId.trim());
    }

    public Estado getEstado() { return estado; }

    public void setEstado(Estado estado) {
        this.estado = Objects.requireNonNull(estado);
    }

    public boolean isSubreplicado(int r) {
        return replicas.size() < r;
    }

    public boolean isSubreplicado() {
        return isSubreplicado(Wire.getR());
    }

    /** Cria uma cópia defensiva isolada (snapshot) para leitura segura fora de locks. */
    public EntradaCatalogo copiar() {
        return new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, new LinkedHashSet<>(replicas), estado);
    }

    /** Formato: chunkId;lsnDe;lsnAte;tamanho;replicas;estado */
    public String toCatalogLine() {
        String listaReplicas = String.join(",", replicas);
        return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";" + listaReplicas + ";" + estado.name();
    }

    public static EntradaCatalogo fromCatalogLine(String linha) {
        String[] partes = linha.trim().split(";", -1);
        if (partes.length < 6) {
            throw new IllegalArgumentException("Linha de catálogo inválida: " + linha);
        }
        String chunkId = partes[0].trim();
        long lsnDe = Long.parseLong(partes[1].trim());
        long lsnAte = Long.parseLong(partes[2].trim());
        long tamanho = Long.parseLong(partes[3].trim());

        List<String> reps = new ArrayList<>();
        String campoReps = partes[4].trim();
        if (!campoReps.isEmpty()) {
            for (String r : campoReps.split(",")) {
                if (!r.isBlank()) {
                    reps.add(r.trim());
                }
            }
        }

        Estado estado = Estado.valueOf(partes[5].trim());
        return new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, reps, estado);
    }
}
