package tpf;

/**
 * Estado de saúde, contabilização de espaço, versão de manifesto anunciada e tempo de resposta
 * dos últimos heartbeats de uma réplica.
 *
 * Protegida pelo monitor do {@link ReplicaRegistry}.
 */
public final class HeartbeatMonitor {

    public enum Estado {
        VIVA,
        SUSPEITA,
        MORTA
    }

    private final String replicaId;
    private Estado estado;
    private long ultimoHb;
    private long usados;
    private long quota;
    private long reservados;
    private long versaoManifesto;
    private double latenciaMediaMs = Double.MAX_VALUE;
    private boolean teveRegressoPendente = false;

    public HeartbeatMonitor(String replicaId) {
        this(replicaId, Estado.MORTA, 0L, 0L, 0L);
    }

    public HeartbeatMonitor(String replicaId, Estado estadoInicial, long usados, long quota, long ultimoHb) {
        this.replicaId = replicaId;
        this.estado = estadoInicial;
        this.usados = usados;
        this.quota = quota;
        this.ultimoHb = ultimoHb;
        this.reservados = 0L;
        this.versaoManifesto = 0L;
    }

    public String getReplicaId()       { return replicaId; }
    public Estado getEstado()          { return estado; }
    public long getUltimoHb()          { return ultimoHb; }
    public long getUsados()            { return usados; }
    public long getQuota()             { return quota; }
    public long getReservados()        { return reservados; }
    public long getVersaoManifesto()   { return versaoManifesto; }
    public double getLatenciaMediaMs() { return latenciaMediaMs; }

    public boolean consumirRegressoPendente() {
        boolean v = teveRegressoPendente;
        teveRegressoPendente = false;
        return v;
    }

    public long getEspacoLivre() {
        return Math.max(0L, quota - usados - reservados);
    }

    /**
     * Atualiza dados reportados no último heartbeat, latência média e versão do manifesto.
     * Devolve o estado anterior.
     */
    public Estado onHeartbeat(long novosUsados, long novaQuota, long novaVersaoManifesto, long tsEnvio, long agora) {
        Estado anterior = this.estado;
        long latencia = Math.max(0L, agora - tsEnvio);
        if (this.latenciaMediaMs == Double.MAX_VALUE) {
            this.latenciaMediaMs = latencia;
        } else {
            this.latenciaMediaMs = 0.7 * this.latenciaMediaMs + 0.3 * latencia;
        }
        if (anterior == Estado.MORTA && this.ultimoHb > 0L) {
            this.teveRegressoPendente = true;
        }
        this.usados = novosUsados;
        this.quota = novaQuota;
        this.versaoManifesto = Math.max(0L, novaVersaoManifesto);
        this.ultimoHb = agora;
        this.estado = Estado.VIVA;
        return anterior;
    }

    public Estado atualizarEstado(long agora) {
        Estado anterior = this.estado;
        if (ultimoHb <= 0L) {
            return anterior;
        }
        long decorrido = agora - ultimoHb;
        if (decorrido >= Wire.MORTA_MS) {
            this.estado = Estado.MORTA;
        } else if (decorrido >= Wire.SUSPEITA_MS && this.estado == Estado.VIVA) {
            this.estado = Estado.SUSPEITA;
        }
        return anterior;
    }

    public void reservar(long tamanho) {
        this.reservados += tamanho;
    }

    public void confirmarReserva(long tamanho) {
        this.reservados = Math.max(0L, this.reservados - tamanho);
        if (!Wire.isFalhaSemReserva()) {
            this.usados += tamanho;
        }
    }

    public void libertarReserva(long tamanho) {
        this.reservados = Math.max(0L, this.reservados - tamanho);
    }

    public void descontarRemocao(long tamanho) {
        this.usados = Math.max(0L, this.usados - tamanho);
    }
}
