package tpf;

import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Member;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.events.session.ReadyEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.commands.build.Commands;
import net.dv8tion.jda.api.requests.GatewayIntent;
import net.dv8tion.jda.api.utils.FileUpload;

import java.io.*;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/**
 * Processo principal do Líder do arquivo distribuído — Sprint E2-04.
 *
 * Integra:
 * - Bot Discord (JDA) e modo opcional local headless (-Dtpf.headless=true) para ensaios automatizados;
 * - Registo local durável (registos.log com fsync) e selagem cifrada com pré-cálculo de desafios de posse;
 * - Hub WebSocket (PubSubHub), ReplicaRegistry, Placement, Catalog atómico;
 * - Reconciler periódico (reparação, excesso, desafios de posse, manifesto);
 * - Recovery (recuperação parcial /recuperar e recuperação total recuperarTudo no arranque sem catalogo.txt).
 */
public class LeaderBot extends ListenerAdapter {

    private static final String GUILD_ID      = "1473639612143505569";
    private static final String CANAL_ARQUIVO = "arquivo";
    private static final String ROLE_ADMIN    = "admin-arquivo";

    private static final class ProcessoReplicacao {
        final String chunkId;
        final long tamanho;
        final Wire.StoreMsg storeMsg;
        final Set<String> tentadas = new LinkedHashSet<>();
        final Set<String> pendentes = new LinkedHashSet<>();
        final Set<String> confirmadas = new LinkedHashSet<>();
        final Set<String> enviadosStore = new LinkedHashSet<>();
        int rondaAtual = 0;

        ProcessoReplicacao(String chunkId, long tamanho, Wire.StoreMsg storeMsg) {
            this.chunkId = chunkId;
            this.tamanho = tamanho;
            this.storeMsg = storeMsg;
        }
    }

    private final Path pastaTrabalho;
    private final Path logFile;
    private final Path eventosFile;
    private final Path seladosDir;
    private final Path replicasFile;
    private final Path catalogoFile;
    private final Path desafiosFile;
    private final Path masterKeyFile;

    private final byte[] masterKey;
    private long ultimoLsn = 0L;
    private Chunk chunkAberto = new Chunk();

    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4);
    private ScheduledFuture<?> tarefaSelagem = null;
    private final Object logLock = new Object();

    private final ReplicaRegistry replicaRegistry;
    private final Catalog catalog;
    private final DesafioStore desafioStore;
    private final PubSubHub hub;
    private final Recovery recovery;
    private final Reconciler reconciler;

    private final ConcurrentMap<String, ProcessoReplicacao> replicacoes = new ConcurrentHashMap<>();
    private final boolean precisaRecuperacaoTotal;
    private volatile boolean emRecuperacaoTotal = false;
    private volatile Recovery.ResultadoRecuperacaoTotal resultadoRecuperacaoTotal = null;

    private ServerSocket ctlServerSocket = null;

    public LeaderBot() throws Exception {
        this(Paths.get("."), Wire.PORTO, true);
    }

    public LeaderBot(int portoHub, boolean iniciarServicosImediatamente) throws Exception {
        this(Paths.get("."), portoHub, iniciarServicosImediatamente);
    }

    public LeaderBot(Path pastaTrabalho, int portoHub, boolean iniciarServicosImediatamente) throws Exception {
        this.pastaTrabalho = Objects.requireNonNull(pastaTrabalho, "pastaTrabalho").toAbsolutePath();
        Files.createDirectories(this.pastaTrabalho);

        this.masterKeyFile = this.pastaTrabalho.resolve(Wire.MASTER_KEY_FILE);
        this.logFile       = this.pastaTrabalho.resolve("registos.log");
        this.eventosFile   = this.pastaTrabalho.resolve("eventos-lider.txt");
        this.seladosDir    = this.pastaTrabalho.resolve("selados");
        this.replicasFile  = this.pastaTrabalho.resolve("replicas.txt");
        this.catalogoFile  = this.pastaTrabalho.resolve("catalogo.txt");
        this.desafiosFile  = this.pastaTrabalho.resolve("desafios.txt");

        // Deteta cenário de recuperação total: master.key existe mas catalogo.txt NÃO existe (e replicas.txt existe)
        boolean masterKeyExiste = Files.exists(this.masterKeyFile);
        boolean catalogoExiste = Files.exists(this.catalogoFile);
        boolean replicasExiste = Files.exists(this.replicasFile);
        this.precisaRecuperacaoTotal = masterKeyExiste && !catalogoExiste && replicasExiste;

        // 1. Carrega ou gera master.key
        this.masterKey = Wire.carregarOuGerarMasterKey(this.masterKeyFile);

        // 2. Garante selados/
        Files.createDirectories(this.seladosDir);

        // 3. Lê o último LSN de registos.log
        this.ultimoLsn = carregarUltimoLsn();

        // 4. Catálogo e desafios de posse
        this.catalog = new Catalog(this.catalogoFile);
        this.desafioStore = new DesafioStore(this.desafiosFile);

        // 5. Registo de réplicas e PubSubHub
        this.replicaRegistry = new ReplicaRegistry(this::logEvento);
        this.hub = new PubSubHub(portoHub, this.replicasFile, this::onMensagemTopicoLider,
                this::logEvento, replicaRegistry::permitirNovamente);

        for (String idConhecida : hub.getReplicasRegistadas()) {
            replicaRegistry.registarConhecida(idConhecida);
        }

        // 6. Recovery e Reconciler
        this.recovery = new Recovery(
                this.masterKey,
                this.catalog,
                this.replicaRegistry,
                this.hub,
                this.desafioStore,
                this.logFile,
                this::logEvento,
                this::definirUltimoLsn,
                this::aplicarInventarioRecuperacao,
                () -> this.emRecuperacaoTotal = false
        );

        this.reconciler = new Reconciler(
                this.masterKey,
                this.catalog,
                this.replicaRegistry,
                this.hub,
                this.recovery,
                this.desafioStore,
                this.seladosDir,
                this::logEvento,
                this::registarEnvioReparacao
        );

        if (iniciarServicosImediatamente) {
            iniciarServicosBackground();
        }

        System.out.println("Líder iniciado em " + this.pastaTrabalho
                + " | Último LSN: " + ultimoLsn
                + " | Chunks: " + catalog.listar().size()
                + " | Recuperação total pendente: " + precisaRecuperacaoTotal);
    }

    public final void iniciarServicosBackground() {
        hub.start();

        scheduler.scheduleAtFixedRate(() -> {
            try {
                replicaRegistry.atualizarEstados(System.currentTimeMillis());
            } catch (Exception e) {
                System.err.println("Erro ao atualizar estados das réplicas: " + e.getMessage());
            }
        }, 500L, 500L, TimeUnit.MILLISECONDS);

        if (precisaRecuperacaoTotal) {
            emRecuperacaoTotal = true;
            try {
                System.out.println("catalogo.txt ausente com master.key presente -> a iniciar recuperarTudo()...");
                this.resultadoRecuperacaoTotal = recovery.recuperarTudo();
                System.out.println("recuperarTudo() concluído: " + this.resultadoRecuperacaoTotal);
            } catch (Exception e) {
                logEvento("ERRO;recuperarTudo;" + e.getMessage());
                System.err.println("Erro em recuperarTudo(): " + e.getMessage());
            } finally {
                emRecuperacaoTotal = false;
            }
        }

        reconciler.iniciar();
    }

    private synchronized void definirUltimoLsn(long lsn) {
        this.ultimoLsn = Math.max(this.ultimoLsn, lsn);
    }

    private void aplicarInventarioRecuperacao(String replica, List<String> chunkIds) {
        reconciler.onInventario(replica, chunkIds);
    }

    public void parar() {
        try { reconciler.parar(); } catch (Exception ignored) {}
        try { scheduler.shutdownNow(); } catch (Exception ignored) {}
        try { hub.stop(1000); } catch (Exception ignored) {}
        try {
            if (ctlServerSocket != null && !ctlServerSocket.isClosed()) {
                ctlServerSocket.close();
            }
        } catch (Exception ignored) {}
    }

    public PubSubHub getHub()                 { return hub; }
    public ReplicaRegistry getReplicaRegistry(){ return replicaRegistry; }
    public Catalog getCatalog()               { return catalog; }
    public Reconciler getReconciler()         { return reconciler; }
    public Recovery getRecovery()             { return recovery; }
    public DesafioStore getDesafioStore()     { return desafioStore; }
    public synchronized long getUltimoLsn()   { return ultimoLsn; }
    public Recovery.ResultadoRecuperacaoTotal getResultadoRecuperacaoTotal() { return resultadoRecuperacaoTotal; }

    // ========================  ARRANQUE  ========================

    public static void main(String[] args) throws Exception {
        Path pasta = Paths.get(System.getProperty("tpf.workdir", "."));
        boolean headless = Boolean.getBoolean("tpf.headless");

        if (headless) {
            LeaderBot bot = new LeaderBot(pasta, Wire.PORTO, true);
            int ctlPort = Integer.getInteger("tpf.ctlPort", 0);
            if (ctlPort > 0) {
                bot.iniciarServidorControloLocal(ctlPort);
            } else {
                bot.executarConsolaStdin();
            }
            return;
        }

        String token = carregarToken();
        if (token == null || token.isBlank()) {
            System.err.println("Token não configurado. Usa -Dtoken=... ou BOT_TOKEN=... no .env (ou -Dtpf.headless=true)");
            System.exit(1);
        }

        LeaderBot bot = new LeaderBot(pasta, Wire.PORTO, true);

        JDABuilder.createDefault(token)
                .enableIntents(GatewayIntent.MESSAGE_CONTENT, GatewayIntent.GUILD_MESSAGES)
                .addEventListeners(bot)
                .build();
    }

    /** Servidor TCP local (127.0.0.1) usado apenas em modo -Dtpf.headless=true para scripts de ensaio. */
    public void iniciarServidorControloLocal(int porta) throws IOException {
        ctlServerSocket = new ServerSocket(porta, 50, InetAddress.getLoopbackAddress());
        System.out.println("CONTROL_READY;" + porta);
        System.out.flush();

        while (!ctlServerSocket.isClosed()) {
            try (Socket client = ctlServerSocket.accept();
                 BufferedReader in = new BufferedReader(new InputStreamReader(client.getInputStream(), StandardCharsets.UTF_8));
                 PrintWriter out = new PrintWriter(new OutputStreamWriter(client.getOutputStream(), StandardCharsets.UTF_8), true)) {
                String linha = in.readLine();
                if (linha == null) continue;
                String resp = processarComandoLocal(linha.trim());
                out.println(resp.replace("\n", "\\n"));
                if ("BYE".equals(resp)) {
                    break;
                }
            } catch (IOException e) {
                if (ctlServerSocket.isClosed()) break;
            }
        }
        parar();
    }

    private void executarConsolaStdin() throws IOException {
        System.out.println("HEADLESS_READY");
        System.out.flush();
        try (BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            String linha;
            while ((linha = in.readLine()) != null) {
                String resp = processarComandoLocal(linha.trim());
                System.out.println(resp);
                System.out.flush();
                if ("BYE".equals(resp)) break;
            }
        }
        parar();
    }

    private String processarComandoLocal(String cmd) {
        try {
            if (cmd.equalsIgnoreCase("TOKEN")) {
                String tok = hub.gerarToken();
                logEvento("TOKEN-GERADO");
                return "TOKEN;" + tok;
            } else if (cmd.startsWith("REGISTAR ")) {
                long lsn = registar("ensaio", "local", cmd.substring(9));
                return "OK;" + lsn;
            } else if (cmd.startsWith("RAJADA ")) {
                String[] p = cmd.split("\\s+");
                int n = Integer.parseInt(p[1]);
                long intervalo = Long.parseLong(p[2]);
                boolean async = false;
                int payloadBytes = 0;
                for (int idx = 3; idx < p.length; idx++) {
                    if ("ASYNC".equalsIgnoreCase(p[idx])) async = true;
                    else if (p[idx].startsWith("BYTES=")) payloadBytes = Integer.parseInt(p[idx].substring(6));
                }
                final int extraLen = payloadBytes;
                final String sufixo = (extraLen > 0) ? (" " + "X".repeat(extraLen)) : " payload-ensaio-tpf-e204";
                Runnable r = () -> {
                    try {
                        for (int i = 1; i <= n; i++) {
                            registar("admin", "rajada", "Registo sintetico " + i + sufixo);
                            if (intervalo > 0) Thread.sleep(intervalo);
                        }
                    } catch (Exception ignored) {}
                };
                if (async) {
                    new Thread(r, "rajada-async").start();
                    return "RAJADA_INICIADA;" + n;
                } else {
                    r.run();
                    return "RAJADA_OK;" + ultimoLsn;
                }
            } else if (cmd.startsWith("CONFIG R ")) {
                int novoR = Integer.parseInt(cmd.substring(9).trim());
                configurarR(novoR);
                return "CONFIG_OK;" + novoR;
            } else if (cmd.startsWith("RECUPERAR ")) {
                String[] p = cmd.split("\\s+");
                long de = Long.parseLong(p[1]);
                long ate = Long.parseLong(p[2]);
                Recovery.ResultadoRecuperacao res = recovery.recuperarComDetalhes(de, ate);
                return "RECUPERAR_OK;count=" + res.registos().size()
                        + ";falhas=" + res.falhasIntegridade().size()
                        + ";emFalta=" + res.intervalosEmFalta().size();
            } else if (cmd.equalsIgnoreCase("SELAR")) {
                forcarSelagem();
                return "SELAR_OK";
            } else if (cmd.equalsIgnoreCase("RONDA")) {
                reconciler.ronda();
                return "RONDA_OK";
            } else if (cmd.equalsIgnoreCase("MANIFESTO")) {
                reconciler.publicarManifesto();
                return "MANIFESTO_OK;" + catalog.getVersaoManifesto();
            } else if (cmd.equalsIgnoreCase("ESTADO")) {
                return construirResumoEstado();
            } else if (cmd.equalsIgnoreCase("STATS")) {
                return construirStatsCsv();
            } else if (cmd.equalsIgnoreCase("PING")) {
                return "PONG;" + ultimoLsn + ";" + catalog.listar().size() + ";" + catalog.getVersaoManifesto();
            } else if (cmd.equalsIgnoreCase("SAIR")) {
                return "BYE";
            }
            return "ERRO;comando desconhecido: " + cmd;
        } catch (Exception e) {
            return "ERRO;" + e.getMessage();
        }
    }

    private String construirStatsCsv() {
        replicaRegistry.atualizarEstados(System.currentTimeMillis());
        int r = Wire.getR();
        int menos = 0, igual = 0, mais = 0;
        List<EntradaCatalogo> entradas = catalog.listar();
        for (EntradaCatalogo e : entradas) {
            int c = catalog.copiasNaoMortas(e.getChunkId(), replicaRegistry).size();
            if (c < r) menos++;
            else if (c == r) igual++;
            else mais++;
        }
        StringBuilder sb = new StringBuilder();
        sb.append("R=").append(r)
          .append(";lsn=").append(ultimoLsn)
          .append(";chunks=").append(entradas.size())
          .append(";menos=").append(menos)
          .append(";igual=").append(igual)
          .append(";mais=").append(mais)
          .append(";vMan=").append(catalog.getVersaoManifesto())
          .append(";repEmCurso=").append(reconciler.getReparacoesEmCurso());
        for (HeartbeatMonitor m : replicaRegistry.listarMonitores()) {
            sb.append(";").append(m.getReplicaId()).append("=")
              .append(m.getEstado().name()).append(":")
              .append(m.getUsados()).append("/").append(m.getQuota())
              .append(":v").append(m.getVersaoManifesto());
        }
        return sb.toString();
    }

    private static String carregarToken() throws Exception {
        String token = System.getProperty("token");
        if (token != null) return token;

        token = System.getenv("BOT_TOKEN");
        if (token != null) return token;

        for (Path p : new Path[]{
                Path.of(".env"),
                Path.of("..", ".env"),
                Path.of("..", "..", ".env"),
                Path.of("..", "..", "..", ".env")
        }) {
            if (Files.exists(p)) {
                for (String line : Files.readAllLines(p)) {
                    if (line.startsWith("BOT_TOKEN=")) {
                        return line.substring("BOT_TOKEN=".length()).trim();
                    }
                }
            }
        }
        return null;
    }

    // =================  MOTOR DE REGISTO LOCAL E SELAGEM  =======

    public synchronized long registar(String autor, String canal, String texto) throws Exception {
        long lsn = ++ultimoLsn;
        long instante = System.currentTimeMillis();

        Registo registo = new Registo(lsn, instante, autor, canal, texto);
        escreverRegistoComFsync(registo);
        logEvento("REGISTO", "lsn=" + lsn + ";autor=" + autor + ";canal=" + canal);

        if (chunkAberto.isEmpty()) {
            agendarSelagemPorTempo();
        }

        boolean atingiuLimite = chunkAberto.adicionar(registo);
        if (atingiuLimite) {
            cancelarAgendamento();
            selarEGravarChunk();
        }

        return lsn;
    }

    private void escreverRegistoComFsync(Registo r) throws IOException {
        String linha = r.toLogLine() + "\n";
        byte[] bytes = linha.getBytes(StandardCharsets.UTF_8);

        try (FileOutputStream fos = new FileOutputStream(logFile.toFile(), true);
             FileChannel channel = fos.getChannel()) {
            fos.write(bytes);
            channel.force(true);
        }
    }

    public synchronized void forcarSelagem() {
        cancelarAgendamento();
        selarEGravarChunk();
    }

    private synchronized void selarEGravarChunk() {
        if (chunkAberto.isEmpty()) return;

        try {
            chunkAberto.selar();
            long deLsn = chunkAberto.getPrimeiroLsn();
            long ateLsn = chunkAberto.getUltimoLsn();

            byte[] plaintext = chunkAberto.serializarComPadding();
            ChunkCrypto.Sealed sealed = ChunkCrypto.cifrar(plaintext, masterKey);
            String chunkId = sealed.chunkId();
            byte[] ciphertext = sealed.ciphertext();
            String hdrLine = sealed.hdrLine();
            long tamanho = ciphertext.length;

            // Grava selados/<chunkId>.bin e .hdr atomicamente
            Wire.escreverAtomico(seladosDir.resolve(chunkId + ".bin"), ciphertext);
            Wire.escreverAtomico(seladosDir.resolve(chunkId + ".hdr"), hdrLine + "\n");

            // Pré-calcula DESAFIOS_POR_CHUNK (8) desafios de posse em desafios.txt
            desafioStore.gerarParaChunk(chunkId, ciphertext);

            logEvento("SELADO", "chunkId=" + chunkId + ";de=" + deLsn
                    + ";ate=" + ateLsn + ";tamanho=" + tamanho);

            this.chunkAberto = new Chunk();

            catalog.adicionar(chunkId, deLsn, ateLsn, tamanho);
            Wire.StoreMsg storeMsg = new Wire.StoreMsg(
                    chunkId, sealed.keyVersion(), sealed.saltB64(), sealed.nonceB64(), tamanho, sealed.dadosB64());
            scheduler.execute(() -> iniciarReplicacaoChunk(chunkId, tamanho, storeMsg));

        } catch (Exception e) {
            System.err.println("Erro ao selar chunk: " + e.getMessage());
            logEvento("ERRO;selagem;" + e.getMessage());
        }
    }

    // =================  CAMINHO DE ESCRITA REPLICADA E REPARAÇÕES  ===

    private void iniciarReplicacaoChunk(String chunkId, long tamanho, Wire.StoreMsg storeMsg) {
        ProcessoReplicacao proc = new ProcessoReplicacao(chunkId, tamanho, storeMsg);
        replicacoes.put(chunkId, proc);
        executarRondaReplicacao(proc, 1);
    }

    /**
     * Regista um envio STORE originado pelo Reconciler para que o respetivo ACK passe
     * exatamente pelo mesmo caminho de validação ({@link #tratarAck}) da E2-03.
     */
    private void registarEnvioReparacao(String chunkId, String destino, long tamanho) {
        ProcessoReplicacao proc = replicacoes.computeIfAbsent(
                chunkId, id -> new ProcessoReplicacao(id, tamanho, null));
        synchronized (proc) {
            proc.enviadosStore.add(destino);
            proc.pendentes.add(destino);
        }
        // Se o ACK não chegar em ACK_TIMEOUT_MS, liberta reserva e marca reparação concluída
        scheduler.schedule(() -> {
            boolean expirou;
            synchronized (proc) {
                expirou = proc.pendentes.remove(destino);
                if (expirou) {
                    proc.enviadosStore.remove(destino);
                }
            }
            if (expirou) {
                replicaRegistry.libertar(destino, tamanho);
                reconciler.marcarReparacaoConcluida(chunkId, destino);
            }
        }, Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private void executarRondaReplicacao(ProcessoReplicacao proc, int ronda) {
        List<String> escolhidas;
        int confirmadasAntes;
        int faltam;
        int rAlvo = Wire.getR();

        synchronized (proc) {
            confirmadasAntes = proc.confirmadas.size();
            faltam = rAlvo - confirmadasAntes;
            if (faltam <= 0 || ronda > Wire.MAX_RONDAS) {
                return;
            }

            proc.rondaAtual = ronda;
            logEvento("RONDA;" + proc.chunkId + ";" + ronda);

            escolhidas = replicaRegistry.reserveAndChoose(proc.chunkId, proc.tamanho, faltam, proc.tentadas);

            if (escolhidas.size() < faltam) {
                int possiveis = confirmadasAntes + escolhidas.size();
                logEvento("SUBREPLICADO;" + proc.chunkId + ";" + possiveis + "/" + rAlvo);
            }

            if (escolhidas.isEmpty()) {
                if (ronda < Wire.MAX_RONDAS) {
                    scheduler.schedule(() -> aoExpirarRonda(proc, ronda), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                }
                return;
            }

            for (String repId : escolhidas) {
                proc.tentadas.add(repId);
                proc.pendentes.add(repId);
                proc.enviadosStore.add(repId);
            }
        }

        String msgStore = proc.storeMsg.encode();
        for (String repId : escolhidas) {
            logEvento("COLOCADO;" + proc.chunkId + ";" + repId);
            hub.publish(Wire.topicoReplica(repId), msgStore);
        }

        scheduler.schedule(() -> aoExpirarRonda(proc, ronda), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private void aoExpirarRonda(ProcessoReplicacao proc, int ronda) {
        boolean iniciarProxima = false;
        int proximaRonda = ronda + 1;
        int rAlvo = Wire.getR();

        synchronized (proc) {
            if (proc.rondaAtual != ronda) {
                return;
            }

            for (String pendente : new ArrayList<>(proc.pendentes)) {
                replicaRegistry.libertar(pendente, proc.tamanho);
                proc.pendentes.remove(pendente);
                proc.enviadosStore.remove(pendente);
            }

            int numConfirmadas = proc.confirmadas.size();
            if (numConfirmadas < rAlvo) {
                if (ronda < Wire.MAX_RONDAS) {
                    iniciarProxima = true;
                } else {
                    logEvento("SUBREPLICADO;" + proc.chunkId + ";" + numConfirmadas + "/" + rAlvo);
                }
            }
        }

        if (iniciarProxima) {
            executarRondaReplicacao(proc, proximaRonda);
        }
    }

    // =================  ENCAMINHAMENTO DE MENSAGENS tpf-lider  ===

    private void onMensagemTopicoLider(String idAutenticado, String payload) {
        if (payload == null || payload.isBlank()) return;

        if (payload.startsWith("HB;")) {
            tratarHeartbeat(idAutenticado, payload);
        } else if (payload.startsWith("INVENTARIO;")) {
            tratarInventario(idAutenticado, payload);
        } else if (payload.startsWith("ACK;")) {
            tratarAck(idAutenticado, payload);
        } else if (payload.startsWith("DATA;")) {
            try {
                recovery.onData(idAutenticado, Wire.DataMsg.decode(payload));
            } catch (Exception e) {
                logEvento("ERRO;DATA-invalido;" + idAutenticado + ";" + e.getMessage());
            }
        } else if (payload.startsWith("MANIFESTO;")) {
            try {
                recovery.onManifestoResposta(idAutenticado, Wire.ManifestoMsg.decode(payload));
            } catch (Exception e) {
                logEvento("ERRO;MANIFESTO-invalido;" + idAutenticado + ";" + e.getMessage());
            }
        } else if (payload.startsWith("POSSE;")) {
            try {
                reconciler.onPosse(idAutenticado, Wire.PosseMsg.decode(payload));
            } catch (Exception e) {
                logEvento("ERRO;POSSE-invalido;" + idAutenticado + ";" + e.getMessage());
            }
        } else {
            logEvento("ERRO;mensagem-desconhecida;" + idAutenticado + ";" + payload);
        }
    }

    private void tratarHeartbeat(String idAutenticado, String payload) {
        try {
            Wire.HbMsg hb = Wire.HbMsg.decode(payload);
            if (!hb.replica().equals(idAutenticado)) {
                logEvento("ERRO;HB-id-divergente;" + idAutenticado + ";" + hb.replica());
                return;
            }
            replicaRegistry.onHeartbeat(idAutenticado, hb.usados(), hb.quota(),
                    hb.versaoManifesto(), hb.tsEnvio(), System.currentTimeMillis());
        } catch (Exception e) {
            logEvento("ERRO;HB-invalido;" + idAutenticado + ";" + e.getMessage());
        }
    }

    private void tratarInventario(String idAutenticado, String payload) {
        try {
            Wire.InventarioMsg inv = Wire.InventarioMsg.decode(payload);
            if (!inv.replica().equals(idAutenticado)) {
                logEvento("ERRO;INVENTARIO-id-divergente;" + idAutenticado + ";" + inv.replica());
                return;
            }
            logEvento("INVENTARIO;" + idAutenticado + ";" + inv.pedido() + ";" + inv.chunkIds().size());

            // Notifica o Recovery caso seja resposta ao INVENTARIO? de recuperarTudo()
            recovery.onInventarioResposta(idAutenticado, inv);

            // Durante recuperarTudo() (antes do catálogo existir), não dispara DELETE prematuro
            if (!emRecuperacaoTotal) {
                reconciler.onInventario(idAutenticado, inv.chunkIds());
            } else {
                replicaRegistry.onInventario(idAutenticado, inv.chunkIds());
            }
        } catch (Exception e) {
            logEvento("ERRO;INVENTARIO-invalido;" + idAutenticado + ";" + e.getMessage());
        }
    }

    private void tratarAck(String idAutenticado, String payload) {
        String[] partes = payload.split(";", -1);
        if (partes.length != 4) {
            logEvento("ERRO;formato-ACK-invalido;" + idAutenticado);
            return;
        }

        String idMsg = partes[1].trim();
        String chunkId = partes[2].trim();
        String sha256 = partes[3].trim();

        if (!idMsg.equals(idAutenticado)) {
            logEvento("ACK-REJEITADO;" + chunkId + ";" + idAutenticado + ";id-divergente");
            return;
        }
        if (!sha256.equalsIgnoreCase(chunkId)) {
            logEvento("ACK-REJEITADO;" + chunkId + ";" + idAutenticado + ";hash-invalido");
            return;
        }

        ProcessoReplicacao proc = replicacoes.get(chunkId);
        if (proc == null) {
            logEvento("ACK-REJEITADO;" + chunkId + ";" + idAutenticado + ";store-nao-enviado");
            return;
        }

        synchronized (proc) {
            if (!proc.enviadosStore.contains(idAutenticado)) {
                logEvento("ACK-REJEITADO;" + chunkId + ";" + idAutenticado + ";store-nao-enviado");
                return;
            }
            boolean eraPendente = proc.pendentes.remove(idAutenticado);
            if (!eraPendente) {
                return; // ACK duplicado ou atrasado já tratado/expirado
            }
            replicaRegistry.confirmarReserva(idAutenticado, proc.tamanho);
            proc.confirmadas.add(idAutenticado);
        }

        reconciler.marcarReparacaoConcluida(chunkId, idAutenticado);
        logEvento("ACK;" + chunkId + ";" + idAutenticado);

        try {
            boolean passouADuravel = catalog.confirmar(chunkId, idAutenticado);
            if (passouADuravel) {
                logEvento("DURAVEL;" + chunkId);
            }
        } catch (IOException e) {
            logEvento("ERRO;catalogo-confirmar;" + chunkId + ";" + e.getMessage());
        }
    }

    public void configurarR(int novoR) {
        Wire.setR(novoR);
        logEvento("CONFIG;R=" + novoR);
    }

    // =================  /estado  =================

    public String construirResumoEstado() {
        replicaRegistry.atualizarEstados(System.currentTimeMillis());

        int rAlvo = Wire.getR();
        StringBuilder sb = new StringBuilder();
        sb.append("📊 **Estado do Arquivo Distribuído**\n\n");

        List<HeartbeatMonitor> monitores = replicaRegistry.listarMonitores();
        sb.append("**Réplicas (").append(monitores.size()).append("):**\n");
        if (monitores.isEmpty()) {
            sb.append("_Nenhuma réplica registada._\n");
        } else {
            for (HeartbeatMonitor m : monitores) {
                int numChunks = catalog.contarChunksReplica(m.getReplicaId());
                sb.append(String.format("• `%s` — **%s** | ocupação: `%d` / `%d` bytes | chunks: `%d` | manifesto: `v%d`%n",
                        m.getReplicaId(), m.getEstado().name(), m.getUsados(), m.getQuota(),
                        numChunks, m.getVersaoManifesto()));
            }
        }

        List<EntradaCatalogo> entradas = catalog.listar();
        int totalSelado = 0, totalDuravel = 0;
        int menosQueR = 0, igualAR = 0, maisQueR = 0;

        for (EntradaCatalogo e : entradas) {
            if (e.getEstado() == EntradaCatalogo.Estado.SELADO) totalSelado++;
            else if (e.getEstado() == EntradaCatalogo.Estado.DURAVEL) totalDuravel++;

            int copias = catalog.copiasNaoMortas(e.getChunkId(), replicaRegistry).size();
            if (copias < rAlvo) menosQueR++;
            else if (copias == rAlvo) igualAR++;
            else maisQueR++;
        }

        sb.append("\n**Catálogo & Manutenção (Total = ").append(entradas.size())
          .append(", R = ").append(rAlvo).append("):**\n");
        sb.append("• Versão do manifesto: **v").append(catalog.getVersaoManifesto()).append("**\n");
        sb.append("• `SELADO`: **").append(totalSelado).append("** | `DURAVEL`: **").append(totalDuravel).append("**\n");
        sb.append("• Cópias `< R`: **").append(menosQueR)
          .append("** | `== R`: **").append(igualAR)
          .append("** | `> R`: **").append(maisQueR).append("**\n");
        sb.append("• Reparações em curso: **").append(reconciler.getReparacoesEmCurso()).append("**\n");

        return sb.toString();
    }

    // =================  TEMPORIZADORES E LOGS AUXILIARES  =======

    private void agendarSelagemPorTempo() {
        cancelarAgendamento();
        tarefaSelagem = scheduler.schedule(() -> {
            synchronized (this) {
                if (!chunkAberto.isEmpty()) {
                    selarEGravarChunk();
                }
            }
        }, Wire.SELAGEM_MS, TimeUnit.MILLISECONDS);
    }

    private void cancelarAgendamento() {
        if (tarefaSelagem != null && !tarefaSelagem.isDone()) {
            tarefaSelagem.cancel(false);
            tarefaSelagem = null;
        }
    }

    private long carregarUltimoLsn() throws IOException {
        if (!Files.exists(logFile)) return 0L;
        List<String> linhas = Files.readAllLines(logFile, StandardCharsets.UTF_8);
        for (int i = linhas.size() - 1; i >= 0; i--) {
            String l = linhas.get(i).trim();
            if (!l.isBlank()) {
                try {
                    return Registo.fromLogLine(l).getLsn();
                } catch (Exception ignored) {}
            }
        }
        return 0L;
    }

    public void logEvento(String descricao) {
        String linha = System.currentTimeMillis() + ";" + descricao + "\n";
        synchronized (logLock) {
            try {
                Files.writeString(eventosFile, linha, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException ignored) {}
        }
    }

    private void logEvento(String evento, String detalhe) {
        logEvento(evento + ";" + detalhe);
    }

    // =================  REGISTO DE COMANDOS DISCORD  ============

    @Override
    public void onReady(ReadyEvent event) {
        var guild = event.getJDA().getGuildById(GUILD_ID);
        if (guild == null) {
            System.err.println("Servidor não encontrado: " + GUILD_ID);
            return;
        }

        guild.updateCommands().addCommands(
                Commands.slash("registar", "Registar um texto no arquivo")
                        .addOption(OptionType.STRING, "texto", "Texto a registar", true),
                Commands.slash("estado", "Ver o estado atual do arquivo"),
                Commands.slash("config", "Configurar o fator de replicação")
                        .addOption(OptionType.INTEGER, "r", "Novo fator de replicação", true),
                Commands.slash("recuperar", "Recuperar registos por intervalo de LSN")
                        .addOption(OptionType.INTEGER, "de", "LSN inicial (inclusive)", true)
                        .addOption(OptionType.INTEGER, "ate", "LSN final (inclusive)", true),
                Commands.slash("replica-token", "Gerar um token de registo para uma nova réplica"),
                Commands.slash("replica-remover", "Remover uma réplica registada")
                        .addOption(OptionType.STRING, "id", "Identificador da réplica a remover", true),
                Commands.slash("rajada", "Enviar uma rajada de registos de teste")
                        .addOption(OptionType.INTEGER, "n", "Número de registos", true)
                        .addOption(OptionType.INTEGER, "intervaloms", "Intervalo entre registos (ms)", true)
        ).queue(
                cmds -> System.out.println("Comandos registados no servidor: " + cmds.size()),
                err  -> System.err.println("Erro ao registar comandos: " + err.getMessage())
        );

        System.out.println("Bot online: " + event.getJDA().getSelfUser().getName());
    }

    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {
        String cmd = event.getName();

        if (cmd.equals("config") || cmd.equals("replica-token")
                || cmd.equals("replica-remover") || cmd.equals("rajada")) {
            Member member = event.getMember();
            boolean temPermissao = member != null
                    && member.getRoles().stream().anyMatch(r -> r.getName().equals(ROLE_ADMIN));
            if (!temPermissao) {
                event.reply("❌ Sem permissão. É necessário o papel `" + ROLE_ADMIN + "`.")
                        .setEphemeral(true).queue();
                return;
            }
        }

        switch (cmd) {
            case "registar" -> {
                String texto = Objects.requireNonNull(event.getOption("texto")).getAsString();
                try {
                    long lsn = registar(event.getUser().getName(), "slash", texto);
                    event.reply("Registado com LSN " + lsn).queue();
                } catch (Exception e) {
                    event.reply("❌ Erro ao registar: " + e.getMessage()).setEphemeral(true).queue();
                }
            }

            case "estado" -> event.reply(construirResumoEstado()).queue();

            case "config" -> {
                long r = Objects.requireNonNull(event.getOption("r")).getAsLong();
                if (r < 1) {
                    event.reply("❌ Valor inválido: r deve ser ≥ 1").setEphemeral(true).queue();
                    return;
                }
                configurarR((int) r);
                event.reply("✅ Fator de replicação atualizado para **R = " + r
                        + "**. O reconciliador irá convergir automaticamente.").queue();
            }

            case "recuperar" -> {
                long de  = Objects.requireNonNull(event.getOption("de")).getAsLong();
                long ate = Objects.requireNonNull(event.getOption("ate")).getAsLong();
                if (de < 1 || ate < 1 || de > ate) {
                    event.reply("❌ Intervalo inválido: de=" + de + ", ate=" + ate).setEphemeral(true).queue();
                    return;
                }
                event.deferReply().queue();
                scheduler.execute(() -> {
                    try {
                        Recovery.ResultadoRecuperacao res = recovery.recuperarComDetalhes(de, ate);
                        StringBuilder cabecalho = new StringBuilder();
                        cabecalho.append("📦 **Recuperação LSN ").append(de).append("..").append(ate).append("**\n");
                        cabecalho.append("• Registos recuperados: **").append(res.registos().size()).append("**\n");
                        cabecalho.append("• Réplicas usadas: `")
                                 .append(res.replicasUsadas().isEmpty() ? "nenhuma" : String.join(", ", new LinkedHashSet<>(res.replicasUsadas().values())))
                                 .append("`\n");
                        if (!res.falhasIntegridade().isEmpty()) {
                            cabecalho.append("• ⚠️ Falhas de integridade contornadas: ")
                                     .append(res.falhasIntegridade().size()).append(" (`")
                                     .append(String.join("; ", res.falhasIntegridade())).append("`)\n");
                        }
                        if (!res.intervalosEmFalta().isEmpty()) {
                            cabecalho.append("• ❌ LSNs irrecuperáveis: `")
                                     .append(String.join(", ", res.intervalosEmFalta())).append("`\n");
                        }

                        StringBuilder corpo = new StringBuilder();
                        for (Registo r : res.registos()) {
                            corpo.append(String.format("`#%d` [%s/%s] %s%n",
                                    r.getLsn(), r.getAutor(), r.getCanal(), r.getTexto()));
                        }

                        String tudo = cabecalho + "\n" + corpo;
                        if (tudo.length() <= 1900) {
                            event.getHook().sendMessage(tudo).queue();
                        } else {
                            byte[] anexo = corpo.toString().getBytes(StandardCharsets.UTF_8);
                            event.getHook().sendMessage(cabecalho.toString())
                                    .addFiles(FileUpload.fromData(anexo, "recuperacao-" + de + "-" + ate + ".txt"))
                                    .queue();
                        }
                    } catch (Exception e) {
                        event.getHook().sendMessage("❌ Erro na recuperação: " + e.getMessage()).queue();
                    }
                });
            }

            case "replica-token" -> {
                String token = hub.gerarToken();
                logEvento("TOKEN-GERADO");
                event.reply("🔑 Token de uso único (válido durante 10 minutos):\n`" + token + "`")
                        .setEphemeral(true)
                        .queue();
            }

            case "replica-remover" -> {
                String id = Objects.requireNonNull(event.getOption("id")).getAsString().trim();
                try {
                    boolean removidaHub = hub.removerReplica(id);
                    replicaRegistry.remover(id);
                    logEvento("REPLICA-REMOVIDA;" + id);
                    if (removidaHub) {
                        event.reply("✅ Réplica `" + id + "` removida, chave revogada e excluída da colocação.").queue();
                    } else {
                        event.reply("ℹ️ Réplica `" + id + "` excluída da colocação (não constava em `replicas.txt`).").queue();
                    }
                } catch (Exception e) {
                    event.reply("❌ Erro ao remover réplica `" + id + "`: " + e.getMessage())
                            .setEphemeral(true).queue();
                }
            }

            case "rajada" -> {
                long n = Objects.requireNonNull(event.getOption("n")).getAsLong();
                long intervaloMs = Objects.requireNonNull(event.getOption("intervaloms")).getAsLong();
                if (n < 1 || intervaloMs < 0) {
                    event.reply("❌ Parâmetros inválidos para rajada").setEphemeral(true).queue();
                    return;
                }
                event.reply("⚡ A iniciar rajada de " + n + " registos (intervalo=" + intervaloMs + "ms)...").queue();
                new Thread(() -> {
                    try {
                        for (int i = 1; i <= n; i++) {
                            registar("admin", "rajada", "Registo sintético " + i);
                            if (intervaloMs > 0) Thread.sleep(intervaloMs);
                        }
                    } catch (Exception e) {
                        System.err.println("Erro na rajada: " + e.getMessage());
                    }
                }, "discord-rajada").start();
            }

            default -> event.reply("Comando desconhecido: " + cmd).queue();
        }
    }

    @Override
    public void onMessageReceived(MessageReceivedEvent event) {
        if (event.getAuthor().isBot()) return;
        if (!event.getChannel().getName().equals(CANAL_ARQUIVO)) return;

        String autor = event.getAuthor().getName();
        String conteudo = event.getMessage().getContentRaw();

        try {
            long lsn = registar(autor, CANAL_ARQUIVO, conteudo);
            event.getChannel().sendMessage("Registado com LSN " + lsn).queue();
        } catch (Exception e) {
            event.getChannel().sendMessage("❌ Erro ao registar: " + e.getMessage()).queue();
        }
    }
}
