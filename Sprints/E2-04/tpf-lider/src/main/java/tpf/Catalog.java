package tpf;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Catálogo persistente do líder ({@code catalogo.txt}) com versão persistida de manifesto
 * ({@code manifesto.ver}), serialização/desserialização de manifestos e sincronização via
 * {@link ReentrantReadWriteLock} com snapshots imutáveis.
 *
 * Concorrência:
 * - Operações de escrita (adicionar, confirmar, adicionarReplica, removerReplica, substituirPorManifesto)
 *   adquirem o writeLock, atualizam o estado em memória e gravam atomicamente em disco.
 * - Leituras (listar, obter, chunksEntre, copiasNaoMortas, paraManifesto) adquirem o readLock
 *   e devolvem cópias defensivas, impedindo que o Reconciler leia o catálogo a meio de um ACK.
 */
public final class Catalog {

    public static final String MANIFESTO_MAGIC = "TPF-MANIFESTO;1;";

    public record ManifestoConteudo(long versao, List<EntradaCatalogo> entradas) {}

    private final Path ficheiro;
    private final Path ficheiroVersao;
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock(true);
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();

    private long versaoManifesto = 0L;
    private boolean alteradoDesdeUltimoManifesto = false;

    public Catalog() throws IOException {
        this(Paths.get("catalogo.txt"));
    }

    public Catalog(Path ficheiro) throws IOException {
        this.ficheiro = Objects.requireNonNull(ficheiro, "ficheiro");
        this.ficheiroVersao = this.ficheiro.resolveSibling("manifesto.ver");
        carregar();
    }

    public void carregar() throws IOException {
        rwLock.writeLock().lock();
        try {
            entradas.clear();
            if (Files.exists(ficheiro)) {
                List<String> linhas = Files.readAllLines(ficheiro, StandardCharsets.UTF_8);
                for (String linha : linhas) {
                    String l = linha.trim();
                    if (!l.isEmpty()) {
                        EntradaCatalogo e = EntradaCatalogo.fromCatalogLine(l);
                        entradas.put(e.getChunkId(), e);
                    }
                }
            }
            if (Files.exists(ficheiroVersao)) {
                String v = Files.readString(ficheiroVersao, StandardCharsets.UTF_8).trim();
                if (!v.isEmpty()) {
                    versaoManifesto = Long.parseLong(v);
                }
            }
            alteradoDesdeUltimoManifesto = false;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public EntradaCatalogo adicionar(String chunkId, long lsnDe, long lsnAte, long tamanho) throws IOException {
        rwLock.writeLock().lock();
        try {
            EntradaCatalogo entrada = new EntradaCatalogo(
                    chunkId, lsnDe, lsnAte, tamanho, Collections.emptyList(), EntradaCatalogo.Estado.SELADO);
            entradas.put(chunkId, entrada);
            alteradoDesdeUltimoManifesto = true;
            gravarAtomicoInterno();
            return entrada.copiar();
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public void adicionar(EntradaCatalogo entrada) throws IOException {
        Objects.requireNonNull(entrada, "entrada");
        rwLock.writeLock().lock();
        try {
            entradas.put(entrada.getChunkId(), entrada.copiar());
            alteradoDesdeUltimoManifesto = true;
            gravarAtomicoInterno();
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    /**
     * Regista confirmação (ACK válido) de uma réplica para um chunk.
     * Devolve true apenas na transição SELADO -> DURAVEL.
     */
    public boolean confirmar(String chunkId, String replicaId) throws IOException {
        rwLock.writeLock().lock();
        try {
            EntradaCatalogo entrada = entradas.get(chunkId);
            if (entrada == null) {
                return false;
            }

            boolean adicionou = entrada.adicionarReplica(replicaId);
            int numCopias = entrada.getReplicas().size();
            boolean transitouParaDuravel = false;

            if (numCopias >= Wire.W_MIN && numCopias >= Wire.maioria(Wire.getR())) {
                if (entrada.getEstado() == EntradaCatalogo.Estado.SELADO) {
                    entrada.setEstado(EntradaCatalogo.Estado.DURAVEL);
                    transitouParaDuravel = true;
                }
            }

            if (adicionou || transitouParaDuravel) {
                alteradoDesdeUltimoManifesto = true;
                gravarAtomicoInterno();
            }
            return transitouParaDuravel;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    /** Acrescenta uma réplica confirmada ao chunk e persiste atomicamente. */
    public boolean adicionarReplica(String chunkId, String replicaId) throws IOException {
        rwLock.writeLock().lock();
        try {
            EntradaCatalogo entrada = entradas.get(chunkId);
            if (entrada == null) {
                return false;
            }
            boolean mudou = entrada.adicionarReplica(replicaId);
            if (mudou) {
                int numCopias = entrada.getReplicas().size();
                if (numCopias >= Wire.W_MIN && numCopias >= Wire.maioria(Wire.getR())
                        && entrada.getEstado() == EntradaCatalogo.Estado.SELADO) {
                    entrada.setEstado(EntradaCatalogo.Estado.DURAVEL);
                }
                alteradoDesdeUltimoManifesto = true;
                gravarAtomicoInterno();
            }
            return mudou;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    /** Remove uma réplica de um chunk (excesso ou POSSE_FALHOU) e persiste atomicamente. */
    public boolean removerReplica(String chunkId, String replicaId) throws IOException {
        rwLock.writeLock().lock();
        try {
            EntradaCatalogo entrada = entradas.get(chunkId);
            if (entrada == null) {
                return false;
            }
            boolean mudou = entrada.removerReplica(replicaId);
            if (mudou) {
                alteradoDesdeUltimoManifesto = true;
                gravarAtomicoInterno();
            }
            return mudou;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public boolean existeChunk(String chunkId) {
        rwLock.readLock().lock();
        try {
            return entradas.containsKey(chunkId);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public Set<String> copias(String chunkId) {
        rwLock.readLock().lock();
        try {
            EntradaCatalogo entrada = entradas.get(chunkId);
            return (entrada == null) ? Collections.emptySet() : entrada.getReplicas();
        } finally {
            rwLock.readLock().unlock();
        }
    }

    /**
     * Devolve o conjunto de réplicas com cópia confirmada do chunk que não estão MORTA
     * (ou apenas VIVA quando a Falha 4 está ativa).
     */
    public Set<String> copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        Set<String> todas = copias(chunkId);
        Set<String> ativas = new LinkedHashSet<>();
        for (String rep : todas) {
            if (registry.isContabilizadaParaR(rep)) {
                ativas.add(rep);
            }
        }
        return ativas;
    }

    /** Devolve snapshots dos chunks que intersetam o intervalo [lsnDe, lsnAte], ordenados por lsnDe. */
    public List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        rwLock.readLock().lock();
        try {
            List<EntradaCatalogo> resultado = new ArrayList<>();
            for (EntradaCatalogo e : entradas.values()) {
                if (e.getLsnAte() >= lsnDe && e.getLsnDe() <= lsnAte) {
                    resultado.add(e.copiar());
                }
            }
            resultado.sort(Comparator.comparingLong(EntradaCatalogo::getLsnDe));
            return resultado;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public EntradaCatalogo obter(String chunkId) {
        rwLock.readLock().lock();
        try {
            EntradaCatalogo e = entradas.get(chunkId);
            return (e == null) ? null : e.copiar();
        } finally {
            rwLock.readLock().unlock();
        }
    }

    /** Snapshot imutável de todas as entradas do catálogo. */
    public List<EntradaCatalogo> listar() {
        rwLock.readLock().lock();
        try {
            List<EntradaCatalogo> copia = new ArrayList<>(entradas.size());
            for (EntradaCatalogo e : entradas.values()) {
                copia.add(e.copiar());
            }
            return copia;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public int contarChunksReplica(String replicaId) {
        rwLock.readLock().lock();
        try {
            int count = 0;
            for (EntradaCatalogo e : entradas.values()) {
                if (e.getReplicas().contains(replicaId)) {
                    count++;
                }
            }
            return count;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    // =================  MANIFESTO (SERIALIZAÇÃO E VERSÃO)  =================

    public long getVersaoManifesto() {
        rwLock.readLock().lock();
        try {
            return versaoManifesto;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public boolean foiAlterado() {
        rwLock.readLock().lock();
        try {
            return alteradoDesdeUltimoManifesto;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    /**
     * Incrementa a versão do manifesto, persiste-a atomicamente e serializa o catálogo completo
     * com padding até múltiplo de PAD_BYTES (4096 B) para cifra com ChunkCrypto.
     */
    public ManifestoSnapshot prepararNovoManifesto() throws IOException {
        rwLock.writeLock().lock();
        try {
            versaoManifesto++;
            alteradoDesdeUltimoManifesto = false;
            gravarVersaoAtomicoInterno();
            byte[] bytes = serializarManifestoInterno(versaoManifesto);
            return new ManifestoSnapshot(versaoManifesto, bytes);
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public record ManifestoSnapshot(long versao, byte[] plaintextComPadding) {}

    /**
     * Serializa o catálogo completo num formato binário com padding até múltiplo de PAD_BYTES:
     * [int tamanhoPayloadUTF8][UTF-8: "TPF-MANIFESTO;1;<versao>\n" + linhas do catálogo][padding 0x00...]
     */
    public byte[] paraManifesto() {
        rwLock.readLock().lock();
        try {
            return serializarManifestoInterno(versaoManifesto);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    private byte[] serializarManifestoInterno(long versao) {
        StringBuilder sb = new StringBuilder();
        sb.append(MANIFESTO_MAGIC).append(versao).append("\n");
        for (EntradaCatalogo e : entradas.values()) {
            sb.append(e.toCatalogLine()).append("\n");
        }
        byte[] payload = sb.toString().getBytes(StandardCharsets.UTF_8);

        int bruto = 4 + payload.length;
        int resto = bruto % Wire.PAD_BYTES;
        int pad = (resto == 0) ? 0 : (Wire.PAD_BYTES - resto);

        ByteArrayOutputStream baos = new ByteArrayOutputStream(bruto + pad);
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            dos.writeInt(payload.length);
            dos.write(payload);
            if (pad > 0) {
                dos.write(new byte[pad]);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return baos.toByteArray();
    }

    /**
     * Reconstrói a versão e a lista de entradas a partir do texto em claro de um manifesto decifrado.
     */
    public static ManifestoConteudo deManifesto(byte[] dadosComPadding) throws IOException {
        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(dadosComPadding))) {
            int len = dis.readInt();
            if (len < 0 || len > dadosComPadding.length - 4) {
                throw new IllegalArgumentException("Tamanho de manifesto inválido: " + len);
            }
            byte[] payload = new byte[len];
            dis.readFully(payload);
            String texto = new String(payload, StandardCharsets.UTF_8);
            String[] linhas = texto.split("\n");
            if (linhas.length == 0 || !linhas[0].startsWith(MANIFESTO_MAGIC)) {
                throw new IllegalArgumentException("Cabeçalho de manifesto inválido");
            }
            long versao = Long.parseLong(linhas[0].substring(MANIFESTO_MAGIC.length()).trim());
            List<EntradaCatalogo> lista = new ArrayList<>();
            for (int i = 1; i < linhas.length; i++) {
                String l = linhas[i].trim();
                if (!l.isEmpty()) {
                    lista.add(EntradaCatalogo.fromCatalogLine(l));
                }
            }
            return new ManifestoConteudo(versao, lista);
        }
    }

    /**
     * Substitui o catálogo atual pelo conteúdo recuperado de um manifesto, garantindo que
     * a versão persistida fica igual à versão recuperada (para que a próxima seja estritamente superior).
     */
    public void aplicarManifestoRecuperado(ManifestoConteudo conteudo) throws IOException {
        rwLock.writeLock().lock();
        try {
            entradas.clear();
            for (EntradaCatalogo e : conteudo.entradas()) {
                entradas.put(e.getChunkId(), e.copiar());
            }
            this.versaoManifesto = Math.max(this.versaoManifesto, conteudo.versao());
            this.alteradoDesdeUltimoManifesto = false;
            gravarAtomicoInterno();
            gravarVersaoAtomicoInterno();
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public void gravarAtomico() throws IOException {
        rwLock.writeLock().lock();
        try {
            gravarAtomicoInterno();
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    private void gravarAtomicoInterno() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) {
            sb.append(e.toCatalogLine()).append("\n");
        }
        Wire.escreverAtomico(ficheiro, sb.toString());
    }

    private void gravarVersaoAtomicoInterno() throws IOException {
        Wire.escreverAtomico(ficheiroVersao, Long.toString(versaoManifesto) + "\n");
    }
}
