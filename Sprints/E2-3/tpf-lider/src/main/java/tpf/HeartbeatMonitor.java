package tpf;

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
    }

    public String getReplicaId() {
        return replicaId;
    }

    public Estado getEstado() {
        return estado;
    }

    public long getUltimoHb() {
        return ultimoHb;
    }

    public long getUsados() {
        return usados;
    }

    public long getQuota() {
        return quota;
    }

    public long getReservados() {
        return reservados;
    }

    /**
     * Espaço livre efetivo: quota - usados - reservados.
     */
    public long getEspacoLivre() {
        return Math.max(0L, quota - usados - reservados);
    }

    /**
     * Atualiza dados do heartbeat e passa a réplica ao estado VIVA.
     * Devolve o estado anterior (para registo de transição caso tenha mudado).
     */
    public Estado onHeartbeat(long novosUsados, long novaQuota, long agora) {
        Estado anterior = this.estado;
        this.usados = novosUsados;
        this.quota = novaQuota;
        this.ultimoHb = agora;
        this.estado = Estado.VIVA;
        return anterior;
    }

    /**
     * Avalia os limiares SUSPEITA_MS e MORTA_MS relativamente ao último heartbeat.
     * Devolve o estado anterior.
     */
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

    /**
     * Confirma uma reserva após ACK válido: transfere tamanho de reservados para usados.
     */
    public void confirmarReserva(long tamanho) {
        this.reservados = Math.max(0L, this.reservados - tamanho);
        this.usados += tamanho;
    }

    /**
     * Liberta uma reserva pendente quando ACK_TIMEOUT_MS expira sem confirmação.
     */
    public void libertarReserva(long tamanho) {
        this.reservados = Math.max(0L, this.reservados - tamanho);
    }
}
