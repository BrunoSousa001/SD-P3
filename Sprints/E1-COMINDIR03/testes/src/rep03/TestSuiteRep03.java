package rep03;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/**
 * Suite de testes automatizados para a COMINDIR03.
 *
 * Usa um servidor HTTP local (JDK com.sun.net.httpserver.HttpServer) que emula os endpoints
 * /api/v0/pubsub/pub e /api/v0/pubsub/sub do Kubo/IPFS, permitindo executar os processos reais
 * (PartitionLeader, AlarmProcessor, Producer, PartitionReplica e CausalCheck) sem depender de
 * daemon IPFS externo.
 */
public class TestSuiteRep03 {

    private static Path raizComindir03;
    private static int falhas = 0;

    public static void main(String[] args) throws Exception {
        raizComindir03 = Paths.get(args.length > 0 ? args[0] : ".").toAbsolutePath().normalize();
        Path workRoot = raizComindir03.resolve("testes").resolve("work");
        limparPasta(workRoot);
        Files.createDirectories(workRoot);

        System.out.println("=================================================================");
        System.out.println("  COMINDIR03 · Suite de Testes Automatizados");
        System.out.println("=================================================================\n");

        correr("Testes unitários (VectorClock, SensorRecord, Wire, RecordFile, Partitioner)",
                () -> testeUnitarios(workRoot.resolve("unit")));
        correr("Ensaio 7(a) — Reprodução da Figura 1",
                () -> ensaio7a(workRoot.resolve("ensaio-7a")));
        correr("Ensaio 7(b) — Rajada 300 10 com processador parado",
                () -> ensaio7b(workRoot.resolve("ensaio-7b")));
        correr("Ensaio 7(c) — Rajada 300 10 com processador (3 execuções + médias secção 9)",
                () -> ensaio7c(workRoot.resolve("ensaio-7c")));
        correr("Ensaio 7(d) — Reinício do líder p2 (retoma de L e V)",
                () -> ensaio7d(workRoot.resolve("ensaio-7d")));
        correr("Ensaio 7(e) — Réplica 1 (p0, p1) sem entrega causal",
                () -> ensaio7e(workRoot.resolve("ensaio-7e")));
        correr("Ensaio 8 — Falhas deliberadas (1 a 5)",
                () -> ensaio8(workRoot.resolve("ensaio-8")));

        System.out.println("\n=================================================================");
        if (falhas == 0) {
            System.out.println("  TODOS OS TESTES PASSARAM COM SUCESSO!");
        } else {
            System.out.println("  TESTES CONCLUÍDOS COM " + falhas + " FALHA(S)!");
        }
        System.out.println("=================================================================");
        System.exit(falhas == 0 ? 0 : 1);
    }

    private interface Teste {
        void run() throws Exception;
    }

    private static void correr(String nome, Teste t) {
        System.out.println(">>> " + nome);
        try {
            t.run();
            System.out.println("    [OK] " + nome + "\n");
        } catch (Throwable e) {
            falhas++;
            System.out.println("    [FALHA] " + nome + ": " + e.getMessage());
            e.printStackTrace(System.out);
            System.out.println();
        }
    }

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError(msg);
    }

    // -------------------------------------------------------------------------
    // Emulador HTTP local do Kubo PubSub (/api/v0/pubsub/pub e /sub)
    // -------------------------------------------------------------------------
    static final class MockIpfsServer implements AutoCloseable {
        private final HttpServer server;
        private final ConcurrentMap<String, CopyOnWriteArrayList<BlockingQueue<String>>> subs = new ConcurrentHashMap<>();
        private final ConcurrentMap<String, java.util.concurrent.atomic.AtomicInteger> totalSubs = new ConcurrentHashMap<>();
        private final ConcurrentMap<String, Long> atrasosPorTopicoMs = new ConcurrentHashMap<>();
        private final ExecutorService pool = Executors.newCachedThreadPool();

        MockIpfsServer() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setExecutor(pool);
            server.createContext("/api/v0/pubsub/pub", this::handlePub);
            server.createContext("/api/v0/pubsub/sub", this::handleSub);
            server.start();
        }

        String apiUrl() {
            return "http://127.0.0.1:" + server.getAddress().getPort() + "/api/v0";
        }

        int port() {
            return server.getAddress().getPort();
        }

        void setAtrasoTopico(String topic, long ms) {
            if (ms <= 0) atrasosPorTopicoMs.remove(topic);
            else atrasosPorTopicoMs.put(topic, ms);
        }

        int contarSubscricoes(String topic) {
            var c = totalSubs.get(topic);
            return c == null ? 0 : c.get();
        }

        void esperarSubscritores(String topic, int minimo, long timeoutMs) throws InterruptedException {
            long fim = System.currentTimeMillis() + timeoutMs;
            while (System.currentTimeMillis() < fim) {
                if (contarSubscricoes(topic) >= minimo) return;
                Thread.sleep(20);
            }
            throw new AssertionError("Timeout à espera de " + minimo + " subscritor(es) em " + topic);
        }

        private void handlePub(HttpExchange ex) throws IOException {
            String topic = decodeTopicQuery(ex.getRequestURI().getQuery());
            byte[] raw = ex.getRequestBody().readAllBytes();
            String body = new String(raw, StandardCharsets.UTF_8);
            String msg = extrairPayloadMultipart(body);

            String encoded = IpfsPubSub.toMultibase(msg);
            String jsonLine = "{\"from\":\"mock\",\"data\":\"" + encoded + "\",\"seqno\":\"uAA\",\"topicIDs\":[\"" + topic + "\"]}\n";

            long atraso = atrasosPorTopicoMs.getOrDefault(topic, 0L);
            List<BlockingQueue<String>> lista = subs.get(topic);
            if (lista != null) {
                if (atraso > 0) {
                    List<BlockingQueue<String>> copia = new ArrayList<>(lista);
                    pool.execute(() -> {
                        try { Thread.sleep(atraso); } catch (InterruptedException ignored) {}
                        for (BlockingQueue<String> q : copia) q.offer(jsonLine);
                    });
                } else {
                    for (BlockingQueue<String> q : lista) q.offer(jsonLine);
                }
            }

            byte[] ok = "".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, ok.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(ok);
            }
        }

        private void handleSub(HttpExchange ex) throws IOException {
            String topic = decodeTopicQuery(ex.getRequestURI().getQuery());
            BlockingQueue<String> q = new LinkedBlockingQueue<>();
            subs.computeIfAbsent(topic, k -> new CopyOnWriteArrayList<>()).add(q);
            totalSubs.computeIfAbsent(topic, k -> new java.util.concurrent.atomic.AtomicInteger()).incrementAndGet();

            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(200, 0);
            try (OutputStream os = ex.getResponseBody()) {
                os.write("{\"ready\":true}\n".getBytes(StandardCharsets.UTF_8));
                os.flush();
                while (!Thread.currentThread().isInterrupted()) {
                    String linha = q.poll(200, TimeUnit.MILLISECONDS);
                    if (linha != null) {
                        os.write(linha.getBytes(StandardCharsets.UTF_8));
                        os.flush();
                    }
                }
            } catch (Exception ignored) {
            } finally {
                List<BlockingQueue<String>> lista = subs.get(topic);
                if (lista != null) lista.remove(q);
            }
        }

        private static String decodeTopicQuery(String query) {
            if (query == null) return "";
            for (String p : query.split("&")) {
                if (p.startsWith("arg=")) {
                    return IpfsPubSub.fromMultibase(p.substring(4));
                }
            }
            return "";
        }

        private static String extrairPayloadMultipart(String body) {
            int sep = body.indexOf("\r\n\r\n");
            if (sep < 0) return body.trim();
            String resto = body.substring(sep + 4);
            int fim = resto.indexOf("\r\n--");
            return fim >= 0 ? resto.substring(0, fim) : resto.trim();
        }

        @Override
        public void close() {
            server.stop(0);
            pool.shutdownNow();
        }
    }

    // -------------------------------------------------------------------------
    // Gestão de processos Java filhos
    // -------------------------------------------------------------------------
    private static Process arrancarProcesso(String projeto, String mainClass, Path workDir,
                                            List<String> jvmProps, String... appArgs) throws IOException {
        Files.createDirectories(workDir);
        List<String> cmd = new ArrayList<>();
        cmd.add("java");
        cmd.add("-Dfile.encoding=UTF-8");
        if (jvmProps != null) cmd.addAll(jvmProps);
        cmd.add("-cp");
        cmd.add(raizComindir03.resolve(projeto).resolve("out").toString());
        cmd.add(mainClass);
        cmd.addAll(Arrays.asList(appArgs));

        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.directory(workDir.toFile());
        pb.redirectErrorStream(true);
        pb.redirectOutput(ProcessBuilder.Redirect.DISCARD);
        return pb.start();
    }

    private static void pararProcessos(Process... procs) {
        for (Process p : procs) {
            if (p != null && p.isAlive()) {
                p.destroyForcibly();
                try { p.waitFor(2, TimeUnit.SECONDS); } catch (InterruptedException ignored) {}
            }
        }
    }

    private static int contarLinhas(Path f) throws IOException {
        if (!Files.exists(f)) return 0;
        int c = 0;
        for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
            if (!l.isBlank()) c++;
        }
        return c;
    }

    private static void esperarTotalRegistos(Path dir, int n, int esperado, long timeoutMs) throws Exception {
        long fim = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < fim) {
            int total = 0;
            for (int k = 0; k < n; k++) total += contarLinhas(dir.resolve("lider-p" + k + ".txt"));
            if (total >= esperado) return;
            Thread.sleep(50);
        }
        int atual = 0;
        for (int k = 0; k < n; k++) atual += contarLinhas(dir.resolve("lider-p" + k + ".txt"));
        throw new AssertionError("Timeout: esperados >= " + esperado + " registos, obtidos " + atual);
    }

    private static void esperarEstabilizar(Path dir, int n, long janelaCalmaMs, long timeoutMs) throws Exception {
        long fim = System.currentTimeMillis() + timeoutMs;
        int ultimo = -1;
        long desde = System.currentTimeMillis();
        while (System.currentTimeMillis() < fim) {
            int total = 0;
            for (int k = 0; k < n; k++) total += contarLinhas(dir.resolve("lider-p" + k + ".txt"));
            if (total != ultimo) {
                ultimo = total;
                desde = System.currentTimeMillis();
            } else if (System.currentTimeMillis() - desde >= janelaCalmaMs) {
                return;
            }
            Thread.sleep(50);
        }
    }

    private static void limparPasta(Path dir) throws IOException {
        if (!Files.exists(dir)) return;
        try (var s = Files.walk(dir)) {
            s.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (IOException ignored) {}
            });
        }
    }

    // -------------------------------------------------------------------------
    // Testes Unitários
    // -------------------------------------------------------------------------
    private static void testeUnitarios(Path dir) throws Exception {
        Files.createDirectories(dir);

        // Partitioner (Figura 1)
        Partitioner part = new Partitioner(3);
        check(part.of("S01") == 0, "S01 devia ser p0");
        check(part.of("S02") == 1, "S02 devia ser p1");
        check(part.of("S04") == 0, "S04 devia ser p0");
        check(part.of("ALARM-S02") == 2, "ALARM-S02 devia ser p2");

        // VectorClock
        VectorClock a = VectorClock.parse("0,1,0", 3);
        VectorClock b = VectorClock.parse("1,0,0", 3);
        VectorClock c = VectorClock.parse("0,1,1", 3);
        VectorClock d = VectorClock.parse("2,0,0", 3);
        check(a.compare(c) == VectorClock.Order.BEFORE, "a -> c");
        check(c.compare(a) == VectorClock.Order.AFTER, "c <- a");
        check(b.compare(d) == VectorClock.Order.BEFORE, "b -> d");
        check(b.compare(c) == VectorClock.Order.CONCURRENT, "b || c");
        check(c.compare(d) == VectorClock.Order.CONCURRENT, "c || d");
        check(a.compare(a.copy()) == VectorClock.Order.EQUAL, "a == a.copy()");

        VectorClock m = b.copy();
        m.merge(a);
        m.tick(2);
        check(m.toString().equals("1,1,1"), "merge(b,a)+tick(2) = 1,1,1");

        // SensorRecord & Wire & RecordFile.last()
        check(Wire.LIMIAR_ALARME == 28.0, "LIMIAR_ALARME == 28.0");
        SensorRecord r = SensorRecord.now(1, "S02", 29.3, 1, a);
        SensorRecord r2 = SensorRecord.fromLine(r.toLine(), 3);
        check(r2.getSeq() == 1 && r2.getLamport() == 1 && r2.getVector().equals(a), "round-trip SensorRecord");
        String inMsg = Wire.in("S02", 29.3, 0, new VectorClock(3));
        check(inMsg.equals("IN;S02;29.3;0;0,0,0"), "Wire.in formato: " + inMsg);
        String regMsg = Wire.reg("127.0.0.1", 7001, r);
        check(regMsg.startsWith("REG;127.0.0.1;7001;1;S02;29.3;"), "Wire.reg formato: " + regMsg);

        RecordFile rf = new RecordFile(dir.resolve("teste.txt").toString());
        check(rf.last() == null && rf.lastSeq() == 0, "RecordFile vazio");
        rf.append(r);
        SensorRecord rLast = rf.last();
        check(rLast != null && rLast.getSeq() == 1 && rLast.getLamport() == 1 && rLast.getVector().equals(a), "RecordFile.last()");
    }

    // -------------------------------------------------------------------------
    // Ensaio 7(a) — Reprodução exata da Figura 1
    // -------------------------------------------------------------------------
    private static void ensaio7a(Path dir) throws Exception {
        try (MockIpfsServer ipfs = new MockIpfsServer()) {
            Process l0 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", dir, null, "0", "3", "127.0.0.1", ipfs.apiUrl());
            Process l1 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", dir, null, "1", "3", "127.0.0.1", ipfs.apiUrl());
            Process l2 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", dir, null, "2", "3", "127.0.0.1", ipfs.apiUrl());
            Process proc = arrancarProcesso("rep03-processador", "rep03.AlarmProcessor", dir, null, "3", ipfs.apiUrl());
            try {
                for (int k = 0; k < 3; k++) {
                    ipfs.esperarSubscritores(Wire.topicIn(k), 1, 5000);
                    ipfs.esperarSubscritores(Wire.topicData(k), 1, 5000);
                }

                // Na Figura 1: (1) S02 29.3 gera a=(0,1,0) e alarme c=(0,1,1) antes de Pa observar b;
                // por isso enviamos S02 29.3, aguardamos c em p2, e só depois S01 21.0 e S04 22.5.
                Producer prod = new Producer(3, ipfs.apiUrl());
                prod.enviar("S02", 29.3);
                esperarTotalRegistos(dir, 3, 2, 5000); // a em p1 e c (ALARM-S02) em p2

                prod.enviar("S01", 21.0);
                esperarTotalRegistos(dir, 3, 3, 5000); // b em p0

                prod.enviar("S04", 22.5);
                esperarTotalRegistos(dir, 3, 4, 5000); // d em p0

                SensorRecord ra = new RecordFile(dir.resolve("lider-p1.txt").toString()).last();
                List<SensorRecord> p0 = new RecordFile(dir.resolve("lider-p0.txt").toString()).range(1, 2);
                SensorRecord rc = new RecordFile(dir.resolve("lider-p2.txt").toString()).last();

                check(ra != null && ra.getSeq() == 1 && ra.getLamport() == 1 && ra.getVector().toString().equals("0,1,0"),
                        "Evento a incorreto: " + (ra == null ? "null" : ra.toLine()));
                check(p0.size() == 2 && p0.get(0).getLamport() == 1 && p0.get(0).getVector().toString().equals("1,0,0"),
                        "Evento b incorreto");
                check(rc != null && rc.getSeq() == 1 && rc.getLamport() == 2 && rc.getVector().toString().equals("0,1,1")
                        && rc.getSensorId().equals("ALARM-S02"),
                        "Evento c incorreto: " + (rc == null ? "null" : rc.toLine()));
                check(p0.get(1).getLamport() == 2 && p0.get(1).getVector().toString().equals("2,0,0"),
                        "Evento d incorreto");

                CausalCheck.Resultado res = CausalCheck.analisar(3, dir, null);
                System.out.println("    Figura 1: a=" + ra.getVector() + "(L=" + ra.getLamport() + "), b="
                        + p0.get(0).getVector() + "(L=" + p0.get(0).getLamport() + "), c="
                        + rc.getVector() + "(L=" + rc.getLamport() + "), d="
                        + p0.get(1).getVector() + "(L=" + p0.get(1).getLamport() + ")");
                check(res.semViolacoes(), "CausalCheck reportou violações na Figura 1");
                check(res.causais == 1 && res.concorrentes == 4,
                        "Esperado 1 par causal entre partições (a->c) e 4 concorrentes (a||b, a||d, b||c, c||d); obtido causais="
                                + res.causais + " conc=" + res.concorrentes);
            } finally {
                pararProcessos(proc, l0, l1, l2);
            }
        }
    }

    // -------------------------------------------------------------------------
    // Ensaio 7(b) — Rajada 300 10 com processador parado
    // -------------------------------------------------------------------------
    private static void ensaio7b(Path dir) throws Exception {
        try (MockIpfsServer ipfs = new MockIpfsServer()) {
            Process l0 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", dir, null, "0", "3", "127.0.0.1", ipfs.apiUrl());
            Process l1 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", dir, null, "1", "3", "127.0.0.1", ipfs.apiUrl());
            Process l2 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", dir, null, "2", "3", "127.0.0.1", ipfs.apiUrl());
            try {
                for (int k = 0; k < 3; k++) ipfs.esperarSubscritores(Wire.topicIn(k), 1, 5000);

                Producer prod = new Producer(3, ipfs.apiUrl());
                prod.rajada(300, 10, false);
                esperarTotalRegistos(dir, 3, 300, 10000);

                CausalCheck.Resultado res = CausalCheck.analisar(3, dir, null);
                System.out.printf(Locale.ROOT, "    Sem processador: registos=%d, causais=%d, concorrentes=%d (%.1f%% com L distinto)%n",
                        res.totalRegistos, res.causais, res.concorrentes, 100.0 * res.proporcaoConcorrentesLDistinto());
                check(res.semViolacoes(), "CausalCheck reportou violações em 7(b)");
                check(res.causais == 0, "Sem processador devia haver 0 pares causais entre partições, obtidos: " + res.causais);
                check(res.alarmes == 0, "Sem processador devia haver 0 alarmes");
            } finally {
                pararProcessos(l0, l1, l2);
            }
        }
    }

    // -------------------------------------------------------------------------
    // Ensaio 7(c) — Rajada 300 10 com processador (3 execuções) + Tabela Secção 9
    // -------------------------------------------------------------------------
    private static void ensaio7c(Path dir) throws Exception {
        double somaP0 = 0, somaP1 = 0, somaP2 = 0, somaAlarmes = 0;
        double somaCausais = 0, somaConc = 0, somaConcL = 0, somaPropL = 0;
        double somaSem = 0, somaCom = 0;

        for (int run = 1; run <= 3; run++) {
            Path runDir = dir.resolve("run-" + run);
            try (MockIpfsServer ipfs = new MockIpfsServer()) {
                Process l0 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", runDir, null, "0", "3", "127.0.0.1", ipfs.apiUrl());
                Process l1 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", runDir, null, "1", "3", "127.0.0.1", ipfs.apiUrl());
                Process l2 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", runDir, null, "2", "3", "127.0.0.1", ipfs.apiUrl());
                Process proc = arrancarProcesso("rep03-processador", "rep03.AlarmProcessor", runDir, null, "3", ipfs.apiUrl());
                try {
                    for (int k = 0; k < 3; k++) {
                        ipfs.esperarSubscritores(Wire.topicIn(k), 1, 5000);
                        ipfs.esperarSubscritores(Wire.topicData(k), 1, 5000);
                    }

                    Producer prod = new Producer(3, ipfs.apiUrl());
                    prod.rajada(300, 10, false);
                    esperarTotalRegistos(runDir, 3, 300, 10000);
                    esperarEstabilizar(runDir, 3, 600, 10000);

                    CausalCheck.Resultado res = CausalCheck.analisar(3, runDir, null);
                    System.out.printf(Locale.ROOT,
                            "    Execução %d: p0=%d p1=%d p2=%d | alarmes=%d | causais=%d | conc=%d | concL!=%d (%.1f%%) | REG %.1f -> %.1f B%n",
                            run, res.registosPorParticao[0], res.registosPorParticao[1], res.registosPorParticao[2],
                            res.alarmes, res.causais, res.concorrentes, res.concorrentesLDistinto,
                            100.0 * res.proporcaoConcorrentesLDistinto(), res.mediaRegSemCarimbos, res.mediaRegComCarimbos);

                    check(res.semViolacoes(), "CausalCheck reportou violações em 7(c) run " + run);
                    check(res.alarmes > 0 && res.causais > 0, "Esperados alarmes e pares causais em 7(c)");
                    check(res.alarmesSemOrigem == 0, "Todos os alarmes devem ter leitura de origem como antecedente causal");

                    somaP0 += res.registosPorParticao[0];
                    somaP1 += res.registosPorParticao[1];
                    somaP2 += res.registosPorParticao[2];
                    somaAlarmes += res.alarmes;
                    somaCausais += res.causais;
                    somaConc += res.concorrentes;
                    somaConcL += res.concorrentesLDistinto;
                    somaPropL += 100.0 * res.proporcaoConcorrentesLDistinto();
                    somaSem += res.mediaRegSemCarimbos;
                    somaCom += res.mediaRegComCarimbos;
                } finally {
                    pararProcessos(proc, l0, l1, l2);
                }
            }
        }

        System.out.printf(Locale.ROOT,
                "    MÉDIA 7(c): p0=%.1f / p1=%.1f / p2=%.1f | alarmes=%.1f | causais=%.1f | conc=%.1f | concL!=%.1f (%.1f%%) | REG=%.1f / %.1f B%n",
                somaP0 / 3, somaP1 / 3, somaP2 / 3, somaAlarmes / 3, somaCausais / 3,
                somaConc / 3, somaConcL / 3, somaPropL / 3, somaSem / 3, somaCom / 3);
    }

    // -------------------------------------------------------------------------
    // Ensaio 7(d) — Reinício do líder p2 (L e V continuam dos valores anteriores)
    // -------------------------------------------------------------------------
    private static void ensaio7d(Path dir) throws Exception {
        try (MockIpfsServer ipfs = new MockIpfsServer()) {
            Process l0 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", dir, null, "0", "3", "127.0.0.1", ipfs.apiUrl());
            Process l1 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", dir, null, "1", "3", "127.0.0.1", ipfs.apiUrl());
            Process l2 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", dir, null, "2", "3", "127.0.0.1", ipfs.apiUrl());
            Process proc = arrancarProcesso("rep03-processador", "rep03.AlarmProcessor", dir, null, "3", ipfs.apiUrl());
            try {
                for (int k = 0; k < 3; k++) {
                    ipfs.esperarSubscritores(Wire.topicIn(k), 1, 5000);
                    ipfs.esperarSubscritores(Wire.topicData(k), 1, 5000);
                }

                Producer prod = new Producer(3, ipfs.apiUrl());
                prod.enviar("S02", 29.5); // gera a em p1 e ALARM-S02 em p2 (seq=1, L=2, V=0,1,1)
                esperarTotalRegistos(dir, 3, 2, 5000);

                SensorRecord antes = new RecordFile(dir.resolve("lider-p2.txt").toString()).last();
                check(antes != null && antes.getSeq() == 1 && antes.getLamport() == 2 && antes.getVector().toString().equals("0,1,1"),
                        "Estado inicial de p2 inesperado: " + (antes == null ? "null" : antes.toLine()));

                // Para e reinicia o líder p2
                int subsAntes = ipfs.contarSubscricoes(Wire.topicIn(2));
                pararProcessos(l2);
                Thread.sleep(200);
                l2 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", dir, null, "2", "3", "127.0.0.1", ipfs.apiUrl());
                ipfs.esperarSubscritores(Wire.topicIn(2), subsAntes + 1, 5000);

                // Envia nova leitura que vai diretamente para p2 (S03 -> floorMod("S03".hashCode(), 3) == 2)
                prod.enviar("S03", 23.0);
                esperarTotalRegistos(dir, 3, 3, 5000);

                SensorRecord depois = new RecordFile(dir.resolve("lider-p2.txt").toString()).last();
                check(depois != null && depois.getSeq() == 2 && depois.getLamport() == 3 && depois.getVector().toString().equals("0,1,2"),
                        "Após reinício de p2 esperado seq=2 L=3 V=0,1,2; obtido: " + (depois == null ? "null" : depois.toLine()));

                CausalCheck.Resultado res = CausalCheck.analisar(3, dir, null);
                check(res.semViolacoes(), "CausalCheck reportou violações em 7(d)");
                System.out.println("    Antes do reinício p2: " + antes.toLine());
                System.out.println("    Depois do reinício p2: " + depois.toLine());
            } finally {
                pararProcessos(proc, l0, l1, l2);
            }
        }
    }

    // -------------------------------------------------------------------------
    // Ensaio 7(e) — Réplica 1 (p0 e p1): alarme escrito ANTES da leitura de origem
    // -------------------------------------------------------------------------
    private static void ensaio7e(Path dir) throws Exception {
        // S01 pertence a p0 e ALARM-S01 pertence a p1 (floorMod("ALARM-S01".hashCode(), 3) == 1).
        // Atrasamos ligeiramente o tópico de dados p0 (ou registamos atraso apenas após o processador)
        // — aqui usamos uma réplica 1 que guarda p0 e p1 e um atraso na entrega de p0 só quando
        // necessário, ou simplesmente atrasamos rep03-p0 na subscrição da réplica.
        // Mais simples e 100% real: dois MockIpfs? Não — na rede IPFS, o mesmo tópico rep03-p0 chega
        // ao processador e à réplica com latências diferentes. Simular uma leitura de S01 (p0) + alarme
        // ALARM-S01 (p1) onde a réplica recebe p1 antes de p0 via escrita controlada de atraso:
        // Nota: no mesmo MockIpfsServer, atrasar rep03-p0 atrasa também o processador; por isso,
        // simulamos o cenário real em que o processador está mais próximo do líder p0 do que a réplica 1:
        // a réplica 1 liga-se através de um proxy/delay em rep03-p0? Ainda mais limpo:
        // usamos a própria propriedade -Ddescartar=1 na Réplica 1 não serve porque p0 tem poucos registos;
        // em vez disso, criamos um atraso seletivo por fila (subscritor 2 = Réplica 1) no MockIpfs?
        // Ainda melhor: já temos o MockIpfsServer aqui! Vamos atrasar 150ms a entrega ao 2.º subscritor
        // de rep03-p0 (a Réplica 1, arrancada após o Processador), reproduzindo a latência desigual da rede.
        try (MockIpfsServer ipfs = new MockIpfsServer()) {
            Process l0 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", dir, null, "0", "3", "127.0.0.1", ipfs.apiUrl());
            Process l1 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", dir, null, "1", "3", "127.0.0.1", ipfs.apiUrl());
            Process l2 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", dir, null, "2", "3", "127.0.0.1", ipfs.apiUrl());
            Process proc = arrancarProcesso("rep03-processador", "rep03.AlarmProcessor", dir, null, "3", ipfs.apiUrl());
            Process rep1 = null;
            try {
                for (int k = 0; k < 3; k++) {
                    ipfs.esperarSubscritores(Wire.topicIn(k), 1, 5000);
                    ipfs.esperarSubscritores(Wire.topicData(k), 1, 5000);
                }

                // Arranca a Réplica 1 (guarda p0 e p1) com descarte da seq=1 para forçar retenção/recuperação
                // de p0 (ou seja, p0#1 só chega à Réplica 1 por TCP depois de p1 já ter escrito o alarme!)
                rep1 = arrancarProcesso("rep03-replica", "rep03.PartitionReplica", dir,
                        List.of("-Ddescartar=1"), "1", "0,1", String.valueOf(ipfs.port()));
                ipfs.esperarSubscritores(Wire.topicData(0), 2, 5000);
                ipfs.esperarSubscritores(Wire.topicData(1), 2, 5000);

                Producer prod = new Producer(3, ipfs.apiUrl());
                // 1. S01 29.0 -> p0#1 (descartado pela Réplica 1, mas recebido pelo Processador que gera ALARM-S01 em p1!)
                //    Nota: p1#1 também seria descartado se -Ddescartar=1 for global; por isso primeiro enviamos
                //    uma leitura normal em p1 (S02 20.0 -> p1#1 é descartado, depois p1#2..p1#13 recuperam p1),
                //    ou mais simples: enviamos primeiro S02 20.0 (p1#1 descartado -> mas espera, descartados é um Set<Long> partilhado!).
                //    Como descartados é um Set<Long> partilhado em PartitionReplica, o 1.º seq=1 a chegar é descartado
                //    e o 2.º seq=1 NÃO é descartado! Logo:
                //    - S01 29.0 chega a p0#1 -> descartado em p0 (descartados.add(1) == true)
                //    - Processador recebe p0#1 -> publica ALARM-S01 em p1#1 -> Réplica 1 APLICA p1#1 IMEDIATAMENTE (descartados.add(1) == false)!
                //    - Depois enviamos 11 leituras em p0 (S01 20.0) -> Réplica 1 acumula 11 retidos (> LIMITE_RETIDOS=10),
                //      recupera p0#1 por TCP e escreve p0#1 DEPOIS de p1#1 (ALARM-S01)!
                prod.enviar("S01", 29.0);
                esperarTotalRegistos(dir, 3, 2, 5000);
                Thread.sleep(200);
                for (int i = 0; i < 11; i++) {
                    prod.enviar("S01", 20.0);
                }
                esperarTotalRegistos(dir, 3, 13, 8000);
                Thread.sleep(600);

                Path escritas = dir.resolve("escritas-replica-1.txt");
                CausalCheck.Resultado res = CausalCheck.analisar(3, dir, escritas);
                System.out.println("    Entregas não causais detetadas na Réplica 1 (p0,p1): " + res.entregasNaoCausais);
                check(res.semViolacoes(), "CausalCheck reportou violações em 7(e)");
                check(res.entregasNaoCausais >= 1, "Esperado pelo menos 1 alarme escrito antes da leitura de origem na Réplica 1");
            } finally {
                pararProcessos(rep1, proc, l0, l1, l2);
            }
        }
    }

    // -------------------------------------------------------------------------
    // Ensaio 8 — As 5 falhas deliberadas
    // -------------------------------------------------------------------------
    private static void ensaio8(Path dir) throws Exception {
        // Falha 1: Líder sem merge com V_msg
        {
            Path d = dir.resolve("falha-1-sem-merge");
            try (MockIpfsServer ipfs = new MockIpfsServer()) {
                Process l0 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, List.of("-Dfalha.semMerge=true"), "0", "3", "127.0.0.1", ipfs.apiUrl());
                Process l1 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, List.of("-Dfalha.semMerge=true"), "1", "3", "127.0.0.1", ipfs.apiUrl());
                Process l2 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, List.of("-Dfalha.semMerge=true"), "2", "3", "127.0.0.1", ipfs.apiUrl());
                Process proc = arrancarProcesso("rep03-processador", "rep03.AlarmProcessor", d, null, "3", ipfs.apiUrl());
                try {
                    for (int k = 0; k < 3; k++) {
                        ipfs.esperarSubscritores(Wire.topicIn(k), 1, 5000);
                        ipfs.esperarSubscritores(Wire.topicData(k), 1, 5000);
                    }
                    new Producer(3, ipfs.apiUrl()).enviar("S02", 29.3);
                    esperarTotalRegistos(d, 3, 2, 5000);
                    CausalCheck.Resultado res = CausalCheck.analisar(3, d, null);
                    System.out.println("    Falha 1 (sem merge): causais=" + res.causais + " (esperado 0), alarmesSemOrigem=" + res.alarmesSemOrigem + ", semViolacoes=" + res.semViolacoes());
                    check(res.causais == 0 && res.alarmesSemOrigem == 1, "Falha 1 devia apagar a dependência causal");
                } finally {
                    pararProcessos(proc, l0, l1, l2);
                }
            }
        }

        // Falha 2: Líder que atualiza L sem considerar L_msg
        {
            Path d = dir.resolve("falha-2-sem-lamport-msg");
            try (MockIpfsServer ipfs = new MockIpfsServer()) {
                Process l0 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, List.of("-Dfalha.semLamportMsg=true"), "0", "3", "127.0.0.1", ipfs.apiUrl());
                Process l1 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, List.of("-Dfalha.semLamportMsg=true"), "1", "3", "127.0.0.1", ipfs.apiUrl());
                Process l2 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, List.of("-Dfalha.semLamportMsg=true"), "2", "3", "127.0.0.1", ipfs.apiUrl());
                Process proc = arrancarProcesso("rep03-processador", "rep03.AlarmProcessor", d, null, "3", ipfs.apiUrl());
                try {
                    for (int k = 0; k < 3; k++) {
                        ipfs.esperarSubscritores(Wire.topicIn(k), 1, 5000);
                        ipfs.esperarSubscritores(Wire.topicData(k), 1, 5000);
                    }
                    new Producer(3, ipfs.apiUrl()).enviar("S02", 29.3); // p1: L=1, V=0,1,0 -> p2: L=1 (devia ser 2!), V=0,1,1
                    esperarTotalRegistos(d, 3, 2, 5000);
                    CausalCheck.Resultado res = CausalCheck.analisar(3, d, null);
                    System.out.println("    Falha 2 (sem L_msg): violacoesRelogio=" + res.violacoesRelogio + " (detetada por CausalCheck)");
                    check(res.violacoesRelogio >= 1 && !res.semViolacoes(), "Falha 2 devia ser detetada por CausalCheck");
                } finally {
                    pararProcessos(proc, l0, l1, l2);
                }
            }
        }

        // Falha 3: Líder reiniciado com L e V a zero
        {
            Path d = dir.resolve("falha-3-reinicio-zero");
            try (MockIpfsServer ipfs = new MockIpfsServer()) {
                Process l2 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, null, "2", "3", "127.0.0.1", ipfs.apiUrl());
                try {
                    ipfs.esperarSubscritores(Wire.topicIn(2), 1, 5000);
                    new Producer(3, ipfs.apiUrl()).enviar("S03", 21.0); // p2: seq=1, L=1, V=0,0,1
                    esperarTotalRegistos(d, 3, 1, 5000);
                    int subsAntes = ipfs.contarSubscricoes(Wire.topicIn(2));
                    pararProcessos(l2);
                    Thread.sleep(150);

                    l2 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, List.of("-Dfalha.reinicioZero=true"), "2", "3", "127.0.0.1", ipfs.apiUrl());
                    ipfs.esperarSubscritores(Wire.topicIn(2), subsAntes + 1, 5000);
                    new Producer(3, ipfs.apiUrl()).enviar("S03", 22.0); // p2: seq=2, L=1, V=0,0,1 -> V[2] != seq!
                    esperarTotalRegistos(d, 3, 2, 5000);

                    CausalCheck.Resultado res = CausalCheck.analisar(3, d, null);
                    System.out.println("    Falha 3 (reinício a zero): violacoesVkSeq=" + res.violacoesVkSeq + " (detetada por CausalCheck)");
                    check(res.violacoesVkSeq >= 1 && !res.semViolacoes(), "Falha 3 devia ser detetada por CausalCheck");
                } finally {
                    pararProcessos(l2);
                }
            }
        }

        // Falha 4: Processador que publica o vetor sem copy()
        {
            Path d = dir.resolve("falha-4-sem-copy");
            try (MockIpfsServer ipfs = new MockIpfsServer()) {
                Process l0 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, null, "0", "3", "127.0.0.1", ipfs.apiUrl());
                Process l1 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, null, "1", "3", "127.0.0.1", ipfs.apiUrl());
                Process l2 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, null, "2", "3", "127.0.0.1", ipfs.apiUrl());
                Process proc = arrancarProcesso("rep03-processador", "rep03.AlarmProcessor", d,
                        List.of("-Dfalha.semCopy=true", "-Dfalha.atrasoMs=250"), "3", ipfs.apiUrl());
                try {
                    for (int k = 0; k < 3; k++) {
                        ipfs.esperarSubscritores(Wire.topicIn(k), 1, 5000);
                        ipfs.esperarSubscritores(Wire.topicData(k), 1, 5000);
                    }
                    Producer prod = new Producer(3, ipfs.apiUrl());
                    // Envia S02 29.3 (gera alarme em p2 com Lp=1 e referência a Vp=(0,1,0), mas dorme 250ms antes de serializar)
                    prod.enviar("S02", 29.3);
                    Thread.sleep(60);
                    // Enquanto publicarAlarme dorme, enviamos 3 leituras em p0 -> outra thread do processador altera Vp para (3,1,0)!
                    prod.enviar("S01", 21.0);
                    prod.enviar("S01", 21.5);
                    prod.enviar("S01", 22.0);
                    esperarTotalRegistos(d, 3, 5, 5000);

                    SensorRecord alarme = new RecordFile(d.resolve("lider-p2.txt").toString()).last();
                    CausalCheck.Resultado res = CausalCheck.analisar(3, d, null);
                    System.out.println("    Falha 4 (sem copy): alarme em p2 recebeu L=" + alarme.getLamport()
                            + " V=" + alarme.getVector() + " | violacoesRelogio=" + res.violacoesRelogio);
                    check(alarme.getVector().get(0) > 0 && res.violacoesRelogio >= 1,
                            "Falha 4 devia corromper o vetor publicado (V[0]>0 com L antigo) e violar a condição de relógio");
                } finally {
                    pararProcessos(proc, l0, l1, l2);
                }
            }
        }

        // Falha 5: Produtor com N = 4 e restantes processos com N = 3
        {
            Path d = dir.resolve("falha-5-n-diferente");
            try (MockIpfsServer ipfs = new MockIpfsServer()) {
                Process l0 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, null, "0", "3", "127.0.0.1", ipfs.apiUrl());
                Process l1 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, null, "1", "3", "127.0.0.1", ipfs.apiUrl());
                Process l2 = arrancarProcesso("rep03-lider", "rep03.PartitionLeader", d, null, "2", "3", "127.0.0.1", ipfs.apiUrl());
                try {
                    for (int k = 0; k < 3; k++) ipfs.esperarSubscritores(Wire.topicIn(k), 1, 5000);

                    Producer prodN4 = new Producer(4, ipfs.apiUrl());
                    for (int i = 1; i <= 6; i++) {
                        prodN4.enviar(String.format("S%02d", i), 22.0);
                    }
                    Thread.sleep(400);

                    int total = 0;
                    for (int k = 0; k < 3; k++) total += contarLinhas(d.resolve("lider-p" + k + ".txt"));
                    System.out.println("    Falha 5 (produtor N=4 vs líderes N=3): registos aceites=" + total + " (rejeitados pelos líderes na entrada)");
                    check(total == 0, "Líderes N=3 deviam rejeitar todas as mensagens IN com vetor de dimensão 4");
                } finally {
                    pararProcessos(l0, l1, l2);
                }
            }
        }
    }
}
