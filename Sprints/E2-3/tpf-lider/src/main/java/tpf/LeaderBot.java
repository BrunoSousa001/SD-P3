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

import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

public class LeaderBot extends ListenerAdapter {

    // --- Configuração fixa do servidor de teste ---
    private static final String GUILD_ID      = "1473639612143505569";
    private static final String CANAL_ARQUIVO = "arquivo";
    private static final String ROLE_ADMIN    = "admin-arquivo";

    private static final Path LOG_FILE     = Paths.get("registos.log");
    private static final Path EVENTOS_FILE = Paths.get("eventos-lider.txt");
    private static final Path SELADOS_DIR  = Paths.get("selados");

    // --- Estado de uma replicação de chunk em curso ---
    private static final class ProcessoReplicacao {
        final String chunkId;
        final long tamanho;
        final String hdrB64;
        final String binB64;
        final Set<String> tentadas = new LinkedHashSet<>();
        final Set<String> pendentes = new LinkedHashSet<>();
        final Set<String> confirmadas = new LinkedHashSet<>();
        final Set<String> enviadosStore = new LinkedHashSet<>();
        int rondaAtual = 0;

        ProcessoReplicacao(String chunkId, long tamanho, String hdrB64, String binB64) {
            this.chunkId = chunkId;
            this.tamanho = tamanho;
            this.hdrB64 = hdrB64;
            this.binB64 = binB64;
        }
    }

    // --- Estado do Líder ---
    private final byte[] masterKey;
    private long ultimoLsn = 0;
    private Chunk chunkAberto = new Chunk();

    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4);
    private ScheduledFuture<?> tarefaSelagem = null;
    private final Object logLock = new Object();

    private final ReplicaRegistry replicaRegistry;
    private final Catalog catalog;
    private final PubSubHub hub;
    private final ConcurrentMap<String, ProcessoReplicacao> replicacoes = new ConcurrentHashMap<>();

    public LeaderBot() throws Exception {
        this(Wire.PORTO, true);
    }

    public LeaderBot(int portoHub, boolean iniciarHubImediatamente) throws Exception {
        // 1. Carrega ou gera a master.key (32 bytes)
        this.masterKey = Wire.carregarOuGerarMasterKey();

        // 2. Garante que a pasta selados/ existe
        Files.createDirectories(SELADOS_DIR);

        // 3. Lê o último LSN de registos.log para continuar de onde parou sem saltos
        this.ultimoLsn = carregarUltimoLsn();

        // 4. Inicializa o catálogo (carrega catalogo.txt se existir)
        this.catalog = new Catalog();

        // 5. Inicializa o registo de réplicas e o hub pub/sub WebSocket
        this.replicaRegistry = new ReplicaRegistry(this::logEvento);
        this.hub = new PubSubHub(portoHub, this::onMensagemTopicoLider, this::logEvento,
                replicaRegistry::permitirNovamente);

        for (String idConhecida : hub.getReplicasRegistadas()) {
            replicaRegistry.registarConhecida(idConhecida);
        }

        if (iniciarHubImediatamente) {
            iniciarServicosBackground();
        }

        System.out.println("Líder iniciado com sucesso. Último LSN retomado: " + ultimoLsn
                + " | Chunks no catálogo: " + catalog.listar().size());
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
    }

    public void parar() {
        try {
            scheduler.shutdownNow();
        } catch (Exception ignored) {}
        try {
            hub.stop(1000);
        } catch (Exception ignored) {}
    }

    public PubSubHub getHub() {
        return hub;
    }

    public ReplicaRegistry getReplicaRegistry() {
        return replicaRegistry;
    }

    public Catalog getCatalog() {
        return catalog;
    }

    // ========================  ARRANQUE  ========================

    public static void main(String[] args) throws Exception {
        String token = carregarToken();
        if (token == null || token.isBlank()) {
            System.err.println("Token não configurado. Usa -Dtoken=... ou BOT_TOKEN=... no .env");
            System.exit(1);
        }

        LeaderBot bot = new LeaderBot();

        JDABuilder.createDefault(token)
                .enableIntents(GatewayIntent.MESSAGE_CONTENT, GatewayIntent.GUILD_MESSAGES)
                .addEventListeners(bot)
                .build();
    }

    /** Carrega o token por ordem: propriedade de sistema -> variável de ambiente -> ficheiro .env */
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

    /**
     * Regista duravelmente uma mensagem: LSN sequencial + fsync no registos.log + Chunk aberto.
     */
    public synchronized long registar(String autor, String canal, String texto) throws Exception {
        long lsn = ++ultimoLsn;
        long instante = System.currentTimeMillis();

        Registo registo = new Registo(lsn, instante, autor, canal, texto);

        // 1. Escreve no registos.log e força gravação no disco com fsync (FileChannel.force)
        escreverRegistoComFsync(registo);

        // 2. Regista o evento REGISTO no eventos-lider.txt
        logEvento("REGISTO", "lsn=" + lsn + ";autor=" + autor + ";canal=" + canal);

        // 3. Se for o 1.º registo no chunk aberto, agenda a selagem para daqui a SELAGEM_MS
        if (chunkAberto.isEmpty()) {
            agendarSelagemPorTempo();
        }

        // 4. Adiciona ao chunk aberto
        boolean atingiuLimite = chunkAberto.adicionar(registo);

        // 5. Se o registo fez ultrapassar os 64 KB, sela imediatamente por tamanho
        if (atingiuLimite) {
            cancelarAgendamento();
            selarEGravarChunk();
        }

        return lsn;
    }

    private void escreverRegistoComFsync(Registo r) throws IOException {
        String linha = r.toLogLine() + "\n";
        byte[] bytes = linha.getBytes(StandardCharsets.UTF_8);

        try (FileOutputStream fos = new FileOutputStream(LOG_FILE.toFile(), true);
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

            // 1. Serializa com padding de múltiplos de 4096 bytes
            byte[] plaintext = chunkAberto.serializarComPadding();

            // 2. Cifra com HKDF + AES-256-GCM usando a master.key
            ChunkCrypto.Sealed sealed = ChunkCrypto.cifrar(plaintext, masterKey);
            String chunkId = sealed.chunkId();
            byte[] ciphertext = sealed.ciphertext();
            String hdrLine = sealed.hdrLine();
            long tamanho = ciphertext.length;

            // 3. Grava selados/<chunkId>.bin e selados/<chunkId>.hdr
            Path binFile = SELADOS_DIR.resolve(chunkId + ".bin");
            Path hdrFile = SELADOS_DIR.resolve(chunkId + ".hdr");
            Files.write(binFile, ciphertext);
            Files.writeString(hdrFile, hdrLine + "\n", StandardCharsets.UTF_8);

            // 4. Regista o evento SELADO
            logEvento("SELADO", "chunkId=" + chunkId + ";de=" + deLsn
                    + ";ate=" + ateLsn + ";tamanho=" + tamanho);

            System.out.println("Chunk selado com sucesso: " + chunkId
                    + " [LSN " + deLsn + ".." + ateLsn + "] (" + tamanho + " bytes)");

            // 5. Abre um novo chunk vazio
            this.chunkAberto = new Chunk();

            // 6. Entra no catálogo com estado SELADO e inicia caminho de escrita replicada (E2-03)
            catalog.adicionar(chunkId, deLsn, ateLsn, tamanho);
            scheduler.execute(() -> iniciarReplicacaoChunk(chunkId, tamanho, hdrLine, ciphertext));

        } catch (Exception e) {
            System.err.println("Erro ao selar chunk: " + e.getMessage());
            e.printStackTrace();
        }
    }

    // =================  CAMINHO DE ESCRITA REPLICADA (E2-03)  ===

    private void iniciarReplicacaoChunk(String chunkId, long tamanho, String hdrLine, byte[] ciphertext) {
        String hdrB64 = Base64.getEncoder().encodeToString(hdrLine.getBytes(StandardCharsets.UTF_8));
        String binB64 = Base64.getEncoder().encodeToString(ciphertext);

        ProcessoReplicacao proc = new ProcessoReplicacao(chunkId, tamanho, hdrB64, binB64);
        replicacoes.put(chunkId, proc);

        executarRondaReplicacao(proc, 1);
    }

    private void executarRondaReplicacao(ProcessoReplicacao proc, int ronda) {
        List<String> escolhidas;
        int confirmadasAntes;
        int faltam;

        synchronized (proc) {
            confirmadasAntes = proc.confirmadas.size();
            faltam = Wire.R - confirmadasAntes;
            if (faltam <= 0 || ronda > Wire.MAX_RONDAS) {
                return;
            }

            proc.rondaAtual = ronda;
            logEvento("RONDA " + proc.chunkId + " " + ronda);

            escolhidas = replicaRegistry.reserveAndChoose(proc.chunkId, proc.tamanho, faltam, proc.tentadas);

            if (escolhidas.size() < faltam) {
                int possiveis = confirmadasAntes + escolhidas.size();
                logEvento("SUBREPLICADO " + proc.chunkId + " " + possiveis + "/" + Wire.R);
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

        // Publica STORE em tpf-r-<id> de cada réplica escolhida nesta ronda
        String msgStore = "STORE;" + proc.chunkId + ";" + proc.hdrB64 + ";" + proc.binB64;
        for (String repId : escolhidas) {
            logEvento("STORE " + proc.chunkId + " -> " + repId);
            hub.publish(Wire.topicoReplica(repId), msgStore);
        }

        // Agenda verificação ao fim de ACK_TIMEOUT_MS
        scheduler.schedule(() -> aoExpirarRonda(proc, ronda), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private void aoExpirarRonda(ProcessoReplicacao proc, int ronda) {
        boolean iniciarProxima = false;
        int proximaRonda = ronda + 1;

        synchronized (proc) {
            if (proc.rondaAtual != ronda) {
                return;
            }

            // Liberta reservas das réplicas que não confirmaram dentro de ACK_TIMEOUT_MS
            for (String pendente : new ArrayList<>(proc.pendentes)) {
                replicaRegistry.libertar(pendente, proc.tamanho);
                proc.pendentes.remove(pendente);
                proc.enviadosStore.remove(pendente);
            }

            int numConfirmadas = proc.confirmadas.size();
            if (numConfirmadas < Wire.R) {
                if (ronda < Wire.MAX_RONDAS) {
                    iniciarProxima = true;
                } else {
                    logEvento("SUBREPLICADO " + proc.chunkId + " " + numConfirmadas + "/" + Wire.R);
                }
            }
        }

        if (iniciarProxima) {
            executarRondaReplicacao(proc, proximaRonda);
        }
    }

    /**
     * Recebe em processo todas as mensagens publicadas pelas réplicas em PUB;tpf-lider;...
     * juntamente com o id autenticado da ligação WebSocket que as enviou.
     */
    private void onMensagemTopicoLider(String idAutenticado, String payload) {
        if (payload == null || payload.isBlank()) return;

        if (payload.startsWith("HB;")) {
            tratarHeartbeat(idAutenticado, payload);
        } else if (payload.startsWith("INVENTARIO;")) {
            tratarInventario(idAutenticado, payload);
        } else if (payload.startsWith("ACK;")) {
            tratarAck(idAutenticado, payload);
        } else {
            logEvento("ERRO mensagem desconhecida em tpf-lider de " + idAutenticado + ": " + payload);
        }
    }

    private void tratarHeartbeat(String idAutenticado, String payload) {
        // Formato: HB;<id>;<usados>;<quota>
        String[] partes = payload.split(";", -1);
        if (partes.length != 4) {
            logEvento("ERRO formato HB invalido de " + idAutenticado);
            return;
        }
        String idMsg = partes[1].trim();
        if (!idMsg.equals(idAutenticado)) {
            logEvento("ERRO HB com id divergente: msg=" + idMsg + " ligacao=" + idAutenticado);
            return;
        }
        try {
            long usados = Long.parseLong(partes[2].trim());
            long quota = Long.parseLong(partes[3].trim());
            replicaRegistry.onHeartbeat(idAutenticado, usados, quota, System.currentTimeMillis());
        } catch (NumberFormatException e) {
            logEvento("ERRO valores numericos invalidos em HB de " + idAutenticado);
        }
    }

    private void tratarInventario(String idAutenticado, String payload) {
        // Formato: INVENTARIO;<id>;<chunkId1>,<chunkId2>,...
        String[] partes = payload.split(";", 3);
        if (partes.length < 2) {
            logEvento("ERRO formato INVENTARIO invalido de " + idAutenticado);
            return;
        }
        String idMsg = partes[1].trim();
        if (!idMsg.equals(idAutenticado)) {
            logEvento("ERRO INVENTARIO com id divergente: msg=" + idMsg + " ligacao=" + idAutenticado);
            return;
        }
        List<String> chunks = new ArrayList<>();
        if (partes.length == 3 && !partes[2].isBlank()) {
            for (String c : partes[2].split(",")) {
                if (!c.isBlank()) {
                    chunks.add(c.trim());
                }
            }
        }
        replicaRegistry.onInventario(idAutenticado, chunks);
        logEvento("INVENTARIO " + idAutenticado + " " + chunks.size());
    }

    private void tratarAck(String idAutenticado, String payload) {
        // Formato: ACK;<id>;<chunkId>;<sha256>
        String[] partes = payload.split(";", -1);
        if (partes.length != 4) {
            logEvento("ERRO formato ACK invalido de " + idAutenticado);
            return;
        }

        String idMsg = partes[1].trim();
        String chunkId = partes[2].trim();
        String sha256 = partes[3].trim();

        // 1. O <id> da mensagem tem de ser igual ao id autenticado da ligação que o enviou
        if (!idMsg.equals(idAutenticado)) {
            logEvento("ACK-REJEITADO " + chunkId + " " + idAutenticado + " id-divergente");
            return;
        }

        // 2. O hash tem de ser igual ao chunkId
        if (!sha256.equalsIgnoreCase(chunkId)) {
            logEvento("ACK-REJEITADO " + chunkId + " " + idAutenticado + " hash-invalido");
            return;
        }

        // 3. Essa réplica tem de ter recebido o STORE deste chunk
        ProcessoReplicacao proc = replicacoes.get(chunkId);
        if (proc == null) {
            logEvento("ACK-REJEITADO " + chunkId + " " + idAutenticado + " store-nao-enviado");
            return;
        }

        synchronized (proc) {
            if (!proc.enviadosStore.contains(idAutenticado)) {
                logEvento("ACK-REJEITADO " + chunkId + " " + idAutenticado + " store-nao-enviado");
                return;
            }
            if (proc.confirmadas.contains(idAutenticado)) {
                return; // ACK duplicado já contabilizado
            }

            if (proc.pendentes.remove(idAutenticado)) {
                replicaRegistry.confirmarReserva(idAutenticado, proc.tamanho);
            }
            proc.confirmadas.add(idAutenticado);
        }

        logEvento("ACK " + chunkId + " " + idAutenticado);

        try {
            boolean passouADuravel = catalog.confirmar(chunkId, idAutenticado);
            if (passouADuravel) {
                logEvento("DURAVEL " + chunkId);
            }
        } catch (IOException e) {
            logEvento("ERRO ao atualizar catalogo para " + chunkId + ": " + e.getMessage());
        }
    }

    public String construirResumoEstado() {
        replicaRegistry.atualizarEstados(System.currentTimeMillis());

        StringBuilder sb = new StringBuilder();
        sb.append("📊 **Estado do Arquivo Distribuído**\n\n");

        List<HeartbeatMonitor> monitores = replicaRegistry.listarMonitores();
        sb.append("**Réplicas (").append(monitores.size()).append("):**\n");
        if (monitores.isEmpty()) {
            sb.append("_Nenhuma réplica registada._\n");
        } else {
            for (HeartbeatMonitor m : monitores) {
                int numChunks = catalog.contarChunksReplica(m.getReplicaId());
                sb.append(String.format("• `%s` — **%s** | ocupação: `%d` / `%d` bytes | chunks no catálogo: `%d`%n",
                        m.getReplicaId(), m.getEstado().name(), m.getUsados(), m.getQuota(), numChunks));
            }
        }

        List<EntradaCatalogo> entradas = catalog.listar();
        int totalSelado = 0;
        int totalDuravel = 0;
        int totalSubreplicados = 0;

        for (EntradaCatalogo e : entradas) {
            if (e.getEstado() == EntradaCatalogo.Estado.SELADO) {
                totalSelado++;
            } else if (e.getEstado() == EntradaCatalogo.Estado.DURAVEL) {
                totalDuravel++;
            }
            if (e.isSubreplicado(Wire.R)) {
                totalSubreplicados++;
            }
        }

        sb.append("\n**Chunks no Catálogo (Total = ").append(entradas.size()).append(", R = ").append(Wire.R).append("):**\n");
        sb.append("• `SELADO`: **").append(totalSelado).append("**\n");
        sb.append("• `DURAVEL`: **").append(totalDuravel).append("**\n");
        sb.append("• `Subreplicados (< ").append(Wire.R).append(" cópias)`: **").append(totalSubreplicados).append("**\n");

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
        if (!Files.exists(LOG_FILE)) return 0;
        List<String> linhas = Files.readAllLines(LOG_FILE, StandardCharsets.UTF_8);
        for (int i = linhas.size() - 1; i >= 0; i--) {
            String l = linhas.get(i).trim();
            if (!l.isBlank()) {
                try {
                    return Registo.fromLogLine(l).getLsn();
                } catch (Exception ignored) {}
            }
        }
        return 0;
    }

    private void logEvento(String descricao) {
        String linha = System.currentTimeMillis() + ";" + descricao + "\n";
        synchronized (logLock) {
            try {
                Files.writeString(EVENTOS_FILE, linha, StandardCharsets.UTF_8,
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

    // ================  SLASH COMMANDS  ==========================

    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {
        String cmd = event.getName();

        // Verificação de permissão para comandos de administração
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
                event.reply("`/config` recebido: r=" + r + " — ainda não implementado").queue();
            }

            case "recuperar" -> {
                long de  = Objects.requireNonNull(event.getOption("de")).getAsLong();
                long ate = Objects.requireNonNull(event.getOption("ate")).getAsLong();
                if (de < 1 || ate < 1) {
                    event.reply("❌ Valor inválido: de e ate devem ser ≥ 1").setEphemeral(true).queue();
                    return;
                }
                if (de > ate) {
                    event.reply("❌ Intervalo inválido: de=" + de + " > ate=" + ate).setEphemeral(true).queue();
                    return;
                }
                event.reply("`/recuperar` recebido: de=" + de + ", ate=" + ate + " — ainda não implementado").queue();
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
                    logEvento("REPLICA-REMOVIDA " + id);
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
                }).start();
            }

            default -> event.reply("Comando desconhecido: " + cmd).queue();
        }
    }

    // ================  MENSAGENS NO CANAL #arquivo  =============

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
