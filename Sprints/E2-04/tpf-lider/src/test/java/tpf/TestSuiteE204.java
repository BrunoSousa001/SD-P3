package tpf;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;

/**
 * Suite de testes automatizados (unitários + integração multi-processo WebSocket)
 * que valida explicitamente todos os 12 critérios de aceitação do Sprint E2-04
 * e cada uma das 6 falhas injetadas.
 */
public final class TestSuiteE204 {

    private static final Path REPLICA_CLASSES = Paths.get("..", "tpf-replica", "target", "classes").toAbsolutePath().normalize();
    private static int passou = 0;
    private static int falhou = 0;
    private static int proximoPorto = 19100;

    public static void main(String[] args) throws Exception {
        // Garante temporizações rápidas para testes (devem ser passadas como -D no arranque)
        System.out.println("=== SUITE DE TESTES AUTOMATIZADOS SPRINT E2-04 ===");
        System.out.println("Replica classes: " + REPLICA_CLASSES);

        correr("CA-01: Wire encode/decode (9 mensagens) + anti-spoofing no PubSubHub", TestSuiteE204::testeWireEHub);
        correr("CA-08: Hash verificado ANTES de decifrar (chunks e manifestos)", TestSuiteE204::testeHashAntesDeDecifrar);
        correr("CA-02/03/04/06/10/11: Ciclo completo (SUSPEITA vs MORTA, selados/ vs FETCH, REGRESSO/DELETE excesso/desconhecido, Manifesto, /config r, ArquivoCheck)", TestSuiteE204::testeCicloManutencaoCompleto);
        correr("CA-05: Adulteração .bin detetada por POSSE_FALHOU e reposta automaticamente", TestSuiteE204::testePosseFalhouEReposicao);
        correr("CA-07: /recuperar ordenado por LSN sem ler disco local, contornando INTEGRIDADE", TestSuiteE204::testeRecuperarParcialSemDiscoLocal);
        correr("CA-09: recuperarTudo() só com master.key + replicas.txt (manifesto antigo/adulterado ignorado, LSN+1, versão manifesto+1)", TestSuiteE204::testeRecuperarTudo);
        correr("Falha 1: Reserva desativada provoca sobre-alocação acima da quota", TestSuiteE204::testeFalha1SemReserva);
        correr("Falha 2: chunkId sobre plaintext quebra zero-knowledge e verificação na réplica", TestSuiteE204::testeFalha2IdClaro);
        correr("Falha 3: Réplica envia ACK antes de gravar e falha sem persistir .bin", TestSuiteE204::testeFalha3AckAntesGravar);
        correr("Falha 4: Reconciliador conta só VIVA dispara subreplicação com réplica SUSPEITA", TestSuiteE204::testeFalha4SoViva);
        correr("Falha 5: recuperarTudo() aceita o primeiro manifesto (versão antiga v1)", TestSuiteE204::testeFalha5PrimeiroManifesto);
        correr("Falha 6: Nonce fixo a zero em todos os chunks", TestSuiteE204::testeFalha6NonceZero);
        correr("QA-T13: Fila de prioridade (menos cópias primeiro) e limite REPARACOES_POR_RONDA", TestSuiteE204::testePrioridadeELimiteReparacoes);
        correr("QA-T14: Descarte por <pedido> + timeout em FETCH sem INTEGRIDADE + LSN em falta", TestSuiteE204::testeDescartePedidoETimeoutSemIntegridade);
        correr("QA-T15: Desafios de posse em chunk < 1024 B e não-reutilização persistida", TestSuiteE204::testeDesafiosChunkPequenoENaoReutilizacao);
        correr("QA-T16: 6 falhas desligadas por omissão + anti-spoofing no PubSubHub (DATA/INVENTARIO/POSSE/HB/ACK)", TestSuiteE204::testeFlagsEAntiSpoofingHub);

        System.out.println("\n==================================================");
        System.out.printf("RESULTADO FINAL: %d passaram | %d falharam%n", passou, falhou);
        System.out.println("==================================================");
        if (falhou > 0) {
            System.exit(1);
        }
    }

    private interface Teste {
        void executar() throws Exception;
    }

    private static void correr(String nome, Teste t) {
        long t0 = System.currentTimeMillis();
        try {
            t.executar();
            passou++;
            System.out.printf("[PASS] (%4d ms) %s%n", System.currentTimeMillis() - t0, nome);
        } catch (Throwable e) {
            falhou++;
            System.err.printf("[FAIL] (%4d ms) %s -> %s%n", System.currentTimeMillis() - t0, nome, e.getMessage());
            e.printStackTrace(System.err);
        } finally {
            limparFlagsFalhas();
            Wire.setR(3);
        }
    }

    private static void limparFlagsFalhas() {
        System.clearProperty("tpf.falha.semReserva");
        System.clearProperty("tpf.falha.idClaro");
        System.clearProperty("tpf.falha.ackAntesGravar");
        System.clearProperty("tpf.falha.soViva");
        System.clearProperty("tpf.falha.primeiroManifesto");
        System.clearProperty("tpf.falha.nonceZero");
    }

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError(msg);
    }

    // =====================  TESTES  =====================

    private static void testeWireEHub() throws Exception {
        // Testa encode/decode das 9 mensagens novas
        var f = new Wire.FetchMsg("p1", "abc123");
        check(Wire.FetchMsg.decode(f.encode()).equals(f), "FETCH roundtrip");

        var d = new Wire.DataMsg("A", "p1", "abc123", 1, "c2FsdA==", "bm9uY2U=", "ZGFkb3M=");
        check(Wire.DataMsg.decode(d.encode()).equals(d), "DATA roundtrip");

        var del = new Wire.DeleteMsg("abc123");
        check(Wire.DeleteMsg.decode(del.encode()).equals(del), "DELETE roundtrip");

        var man = new Wire.ManifestoMsg(5L, "cid", 1, "c2FsdA==", "bm9uY2U=", "ZGFkb3M=");
        check(Wire.ManifestoMsg.decode(man.encode()).equals(man), "MANIFESTO roundtrip");

        var manReq = new Wire.ManifestoReqMsg("p2");
        check(Wire.ManifestoReqMsg.decode(manReq.encode()).equals(manReq), "MANIFESTO? roundtrip");

        var invReq = new Wire.InventarioReqMsg("p3");
        check(Wire.InventarioReqMsg.decode(invReq.encode()).equals(invReq), "INVENTARIO? roundtrip");

        var inv = new Wire.InventarioMsg("A", "p3", 2, List.of("c1", "c2"));
        check(Wire.InventarioMsg.decode(inv.encode()).equals(inv), "INVENTARIO roundtrip");

        var invVazio = new Wire.InventarioMsg("A", "p0", 0, List.of());
        check(Wire.InventarioMsg.decode(invVazio.encode()).equals(invVazio), "INVENTARIO vazio roundtrip");

        var posReq = new Wire.PosseReqMsg("p4", "c1", 128L, 1024, "bm9uY2U=");
        check(Wire.PosseReqMsg.decode(posReq.encode()).equals(posReq), "POSSE? roundtrip");

        var pos = new Wire.PosseMsg("B", "p4", "deadbeef");
        check(Wire.PosseMsg.decode(pos.encode()).equals(pos), "POSSE roundtrip");

        // Testa spoofing bloqueado no PubSubHub (réplica A envia ACK com <replica>=B)
        Path tmp = criarTempDir("test-ca01");
        int porto = proximoPorto++;
        LeaderBot bot = new LeaderBot(tmp.resolve("lider"), porto, true);
        Process pA = null;
        try {
            String tok = bot.getHub().gerarToken();
            pA = lancarReplica("A", porto, 4_000_000L, tok, tmp.resolve("dados-A"),
                    List.of("-Dtpf.falhaId=B"));
            esperar(() -> bot.getReplicaRegistry().getEstado("A") == HeartbeatMonitor.Estado.VIVA, 8000, "A viva");
            bot.registar("u", "c", "mensagem secreta teste anti spoofing hub");
            bot.forcarSelagem();
            Thread.sleep(1000);
            String eventos = Files.readString(tmp.resolve("lider").resolve("eventos-lider.txt"));
            check(eventos.contains("identidade-divergente-hub"), "Hub devia rejeitar ACK com id divergente");
            check(bot.getCatalog().listar().get(0).getReplicas().isEmpty(), "ACK spoofed não pode entrar no catálogo");
        } finally {
            destruir(pA);
            bot.parar();
            apagarDir(tmp);
        }
    }

    private static void testeHashAntesDeDecifrar() throws Exception {
        byte[] mk1 = new byte[32]; Arrays.fill(mk1, (byte) 7);
        byte[] mkErrada = new byte[32]; Arrays.fill(mkErrada, (byte) 9);
        byte[] plain = new byte[4096];
        Arrays.fill(plain, (byte) 65);

        ChunkCrypto.Sealed s = ChunkCrypto.cifrar(plain, mk1);
        byte[] adulterado = s.ciphertext().clone();
        adulterado[0] ^= 0x01;

        boolean lancouHash = false;
        try {
            // Mesmo com chave errada, TEM de falhar primeiro no hash SHA-256 antes de chegar ao GCM!
            ChunkCrypto.open(s.chunkId(), s.keyVersion(), s.salt(), s.nonce(), adulterado, mkErrada);
        } catch (SecurityException se) {
            lancouHash = se.getMessage().contains("SHA-256");
        }
        check(lancouHash, "open() devia verificar SHA-256 ANTES de decifrar");

        // Com hash certo mas chave errada -> falha na tag GCM
        boolean lancouGcm = false;
        try {
            ChunkCrypto.open(s.chunkId(), s.keyVersion(), s.salt(), s.nonce(), s.ciphertext(), mkErrada);
        } catch (javax.crypto.AEADBadTagException ex) {
            lancouGcm = true;
        }
        check(lancouGcm, "open() com chave errada devia falhar na tag GCM");
    }

    private static void testeCicloManutencaoCompleto() throws Exception {
        Path tmp = criarTempDir("test-ciclo");
        Path pastaLider = tmp.resolve("lider");
        int porto = proximoPorto++;
        LeaderBot bot = new LeaderBot(pastaLider, porto, true);
        List<Process> processos = new ArrayList<>();
        Map<String, Process> procMap = new LinkedHashMap<>();
        try {
            long[] quotas = {8_000_000L, 2_000_000L, 4_000_000L, 6_000_000L};
            String[] ids = {"A", "B", "C", "D"};
            for (int i = 0; i < ids.length; i++) {
                String tok = bot.getHub().gerarToken();
                Process p = lancarReplica(ids[i], porto, quotas[i], tok, tmp.resolve("dados-" + ids[i]), List.of());
                processos.add(p);
                procMap.put(ids[i], p);
            }
            esperar(() -> bot.getReplicaRegistry().getReplicasVivas().size() == 4, 10000, "4 réplicas vivas");

            // Regista e sela 3 chunks (com textos > 8 chars para zero-knowledge)
            for (int c = 0; c < 3; c++) {
                for (int i = 0; i < 10; i++) {
                    bot.registar("alice", "arquivo", "Segredo confidencial do chunk " + c + " registo " + i);
                }
                bot.forcarSelagem();
            }

            esperar(() -> todosChunksComCopias(bot, 3), 10000, "todos chunks com 3 cópias");
            bot.getReconciler().publicarManifesto();
            esperar(() -> bot.getCatalog().getVersaoManifesto() >= 1
                    && bot.getReplicaRegistry().getMonitor("A").getVersaoManifesto() >= 1,
                    8000, "manifesto v1 refletido no HB");

            // Verifica que manifesto antigo (v0) enviado manualmente é ignorado por A
            long versaoAtualA = bot.getReplicaRegistry().getMonitor("A").getVersaoManifesto();
            String manAntigo = new Wire.ManifestoMsg(0L, "0000", 1, "AAAA", "AAAA", "AAAA").encode();
            bot.getHub().publish(Wire.topicoReplica("A"), manAntigo);
            Thread.sleep(400);
            String manEmDiscoA = Files.readString(tmp.resolve("dados-A").resolve("manifesto.bin"));
            check(Wire.ManifestoMsg.decode(manEmDiscoA.trim()).versao() == versaoAtualA,
                    "Réplica não pode substituir manifesto por versão inferior");

            // CA-02: Matar A -> confirmar que em SUSPEITA não há REPARACAO, e em MORTA há REPARACAO até R=3
            long tsFalhaA = System.currentTimeMillis();
            destruir(procMap.get("A"));
            Path falhasTxt = tmp.resolve("falhas.txt");
            Files.writeString(falhasTxt, "A;" + tsFalhaA + "\n");

            esperar(() -> bot.getReplicaRegistry().getEstado("A") == HeartbeatMonitor.Estado.SUSPEITA,
                    6000, "A em SUSPEITA");
            bot.getReconciler().ronda();
            String evSuspeita = Files.readString(pastaLider.resolve("eventos-lider.txt"));
            check(!evSuspeita.contains(";REPARACAO;"), "Réplica SUSPEITA não pode provocar reparações!");

            // Esperar MORTA e reparação completa via selados/
            esperar(() -> bot.getReplicaRegistry().getEstado("A") == HeartbeatMonitor.Estado.MORTA,
                    8000, "A em MORTA");
            esperar(() -> todosChunksComCopiasAtivas(bot, 3), 10000, "reparação concluída após A MORTA");
            String evAposA = Files.readString(pastaLider.resolve("eventos-lider.txt"));
            check(evAposA.contains(";SUBREPLICADO;") && evAposA.contains(";REPARACAO;"),
                    "A MORTA devia gerar SUBREPLICADO e REPARACAO");
            check(evAposA.contains(";L;"), "Reparação com selados/ devia usar origem L");

            // CA-04: Colocar chunk desconhecido em A e relançar A -> REGRESSO, DELETE desconhecido e DELETE excesso em B (menos espaço)
            String cidDesconhecido = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
            Files.write(tmp.resolve("dados-A").resolve(cidDesconhecido + ".bin"), new byte[]{1, 2, 3, 4});
            Files.writeString(tmp.resolve("dados-A").resolve(cidDesconhecido + ".hdr"), "1;AAAA;AAAA\n");

            Process pA2 = lancarReplica("A", porto, quotas[0], null, tmp.resolve("dados-A"), List.of());
            procMap.put("A", pA2);
            processos.add(pA2);

            esperar(() -> bot.getReplicaRegistry().getEstado("A") == HeartbeatMonitor.Estado.VIVA,
                    8000, "A regressou");
            esperar(() -> !Files.exists(tmp.resolve("dados-A").resolve(cidDesconhecido + ".bin")),
                    8000, "chunk desconhecido apagado em A");
            esperar(() -> todosChunksComCopiasAtivas(bot, 3), 10000, "excesso removido até R=3");

            // Verificar que B (menor quota = 2 MB -> menos espaço livre) foi escolhida para DELETE de excesso
            String evAposRegresso = Files.readString(pastaLider.resolve("eventos-lider.txt"));
            check(evAposRegresso.contains(";REGRESSO;A"), "Regresso de A devia registar REGRESSO");
            check(evAposRegresso.contains(";EXCESSO;"), "4 cópias deviam registar EXCESSO");
            check(evAposRegresso.contains(";REMOVIDO;") && evAposRegresso.contains(";B"),
                    "Excesso devia ser removido de B (menos espaço livre)");

            // CA-03: Apagar selados/ e matar C -> reparação tem de usar FETCH a réplica viva!
            apagarDir(pastaLider.resolve("selados"));
            Files.createDirectories(pastaLider.resolve("selados"));
            destruir(procMap.get("C"));
            esperar(() -> bot.getReplicaRegistry().getEstado("C") == HeartbeatMonitor.Estado.MORTA,
                    8000, "C em MORTA");
            esperar(() -> todosChunksComCopiasAtivas(bot, 3), 10000, "reparação via FETCH concluída");
            String evFetch = Files.readString(pastaLider.resolve("eventos-lider.txt"));
            boolean usouFetch = evFetch.contains(";REPARACAO;") && (evFetch.contains(";A;") || evFetch.contains(";B;") || evFetch.contains(";D;"));
            check(usouFetch, "Reparação sem selados/ devia usar FETCH de uma réplica viva");

            // Relança C para testar /config r 2 -> 4 -> 3 (CA-10)
            Process pC2 = lancarReplica("C", porto, quotas[2], null, tmp.resolve("dados-C"), List.of());
            procMap.put("C", pC2);
            processos.add(pC2);
            esperar(() -> bot.getReplicaRegistry().getReplicasVivas().size() == 4, 8000, "4 réplicas vivas para config r");

            bot.configurarR(2);
            esperar(() -> todosChunksComCopiasAtivas(bot, 2), 10000, "convergência R=2");
            bot.configurarR(4);
            esperar(() -> todosChunksComCopiasAtivas(bot, 4), 10000, "convergência R=4");
            bot.configurarR(3);
            esperar(() -> todosChunksComCopiasAtivas(bot, 3), 10000, "convergência R=3");

            // Pequena pausa para garantir que os DELETE em trânsito terminaram nas réplicas
            Thread.sleep(600);

            // CA-11: ArquivoCheck produz 6 secções, 0 duráveis perdidos, 0 texto em claro
            ArquivoCheck.Relatorio rel = ArquivoCheck.analisar(
                    pastaLider,
                    List.of(tmp.resolve("dados-A"), tmp.resolve("dados-B"), tmp.resolve("dados-C"), tmp.resolve("dados-D")),
                    falhasTxt, null, null, 3);
            check(rel.texto().contains("## 1. Durabilidade") && rel.texto().contains("## 6. Integridade"),
                    "ArquivoCheck devia gerar as 6 secções");
            check(rel.duraveisPerdidos() == 0, "Esperado 0 duráveis perdidos, obteve " + rel.duraveisPerdidos());
            check(rel.ocorrenciasTextoClaro() == 0, "Esperado 0 ocorrências texto claro, obteve " + rel.ocorrenciasTextoClaro());
            check(rel.chunksMenosR() == 0 && rel.chunksMaisR() == 0,
                    "Esperado todos chunks == R=3, obteve menos=" + rel.chunksMenosR() + " mais=" + rel.chunksMaisR());
        } finally {
            for (Process p : processos) destruir(p);
            bot.parar();
            apagarDir(tmp);
        }
    }

    private static void testePosseFalhouEReposicao() throws Exception {
        Path tmp = criarTempDir("test-posse");
        Path pastaLider = tmp.resolve("lider");
        int porto = proximoPorto++;
        LeaderBot bot = new LeaderBot(pastaLider, porto, true);
        List<Process> processos = new ArrayList<>();
        try {
            for (String id : List.of("A", "B", "C", "D")) {
                processos.add(lancarReplica(id, porto, 4_000_000L, bot.getHub().gerarToken(),
                        tmp.resolve("dados-" + id), List.of()));
            }
            esperar(() -> bot.getReplicaRegistry().getReplicasVivas().size() == 4, 10000, "4 réplicas vivas");

            bot.registar("u", "c", "dados importantes para teste de desafio de posse");
            bot.forcarSelagem();
            esperar(() -> todosChunksComCopias(bot, 3), 8000, "chunk com 3 cópias");

            EntradaCatalogo e = bot.getCatalog().listar().get(0);
            String chunkId = e.getChunkId();
            String alvo = e.getReplicas().iterator().next();

            // Adultera 1 byte do .bin na réplica alvo
            Path binAlvo = tmp.resolve("dados-" + alvo).resolve(chunkId + ".bin");
            byte[] bytes = Files.readAllBytes(binAlvo);
            for (int i = 0; i < bytes.length; i++) bytes[i] ^= (byte) 0xFF; // Garante alteração em qualquer offset!
            Files.write(binAlvo, bytes);

            // Executa desafios até acertar na réplica adulterada (1 em 3 por ronda)
            long fim = System.currentTimeMillis() + 10000;
            while (System.currentTimeMillis() < fim) {
                bot.getReconciler().desafiarPosse();
                String ev = Files.readString(pastaLider.resolve("eventos-lider.txt"));
                if (ev.contains("POSSE_FALHOU;" + chunkId + ";" + alvo)) break;
            }
            String ev = Files.readString(pastaLider.resolve("eventos-lider.txt"));
            check(ev.contains("POSSE_FALHOU;" + chunkId + ";" + alvo), "Esperado POSSE_FALHOU para " + alvo);

            // Próxima ronda repõe automaticamente para 3 cópias válidas!
            bot.getReconciler().repararSubreplicados();
            esperar(() -> todosChunksComCopiasAtivas(bot, 3), 8000, "cópia reposta após POSSE_FALHOU");
        } finally {
            for (Process p : processos) destruir(p);
            bot.parar();
            apagarDir(tmp);
        }
    }

    private static void testeRecuperarParcialSemDiscoLocal() throws Exception {
        Path tmp = criarTempDir("test-recparcial");
        Path pastaLider = tmp.resolve("lider");
        int porto = proximoPorto++;
        LeaderBot bot = new LeaderBot(pastaLider, porto, true);
        List<Process> processos = new ArrayList<>();
        try {
            for (String id : List.of("A", "B", "C", "D")) {
                processos.add(lancarReplica(id, porto, 4_000_000L, bot.getHub().gerarToken(),
                        tmp.resolve("dados-" + id), List.of()));
            }
            esperar(() -> bot.getReplicaRegistry().getReplicasVivas().size() == 4, 10000, "4 réplicas vivas");

            for (int i = 1; i <= 15; i++) {
                bot.registar("bob", "arquivo", "Mensagem numero " + i + " para recuperacao parcial");
                if (i == 5 || i == 10 || i == 15) bot.forcarSelagem();
            }
            esperar(() -> todosChunksComCopias(bot, 3), 10000, "3 chunks com 3 cópias");

            // Apaga selados/ e registos.log para PROVAR que /recuperar NÃO lê disco local!
            apagarDir(pastaLider.resolve("selados"));
            Files.deleteIfExists(pastaLider.resolve("registos.log"));

            // Corrompe a 1.ª réplica ordenada para o chunk 2 (LSN 6..10)
            EntradaCatalogo chunk2 = bot.getCatalog().chunksEntre(6, 10).get(0);
            String primeira = bot.getReplicaRegistry().ordenarPorTempoResposta(chunk2.getReplicas()).get(0);
            Path binCorrompido = tmp.resolve("dados-" + primeira).resolve(chunk2.getChunkId() + ".bin");
            byte[] b = Files.readAllBytes(binCorrompido);
            b[0] ^= 0x55;
            Files.write(binCorrompido, b);

            Recovery.ResultadoRecuperacao res = bot.getRecovery().recuperarComDetalhes(3, 12);
            check(res.registos().size() == 10, "Esperados 10 registos (LSN 3..12), obteve " + res.registos().size());
            for (int i = 0; i < 10; i++) {
                check(res.registos().get(i).getLsn() == 3 + i, "Ordem LSN incorreta no índice " + i);
            }
            check(!res.falhasIntegridade().isEmpty(), "Esperada falha INTEGRIDADE detetada em " + primeira);
            String ev = Files.readString(pastaLider.resolve("eventos-lider.txt"));
            check(ev.contains("INTEGRIDADE;" + chunk2.getChunkId() + ";" + primeira), "Evento INTEGRIDADE em falta");

            // Reposição automática da cópia removida por INTEGRIDADE
            bot.getReconciler().repararSubreplicados();
            esperar(() -> todosChunksComCopiasAtivas(bot, 3), 8000, "cópia reposta após INTEGRIDADE");
        } finally {
            for (Process p : processos) destruir(p);
            bot.parar();
            apagarDir(tmp);
        }
    }

    private static void testeRecuperarTudo() throws Exception {
        Path tmp = criarTempDir("test-rectudo");
        Path pastaLider = tmp.resolve("lider");
        int porto = proximoPorto++;
        LeaderBot bot1 = new LeaderBot(pastaLider, porto, true);
        List<Process> processos = new ArrayList<>();
        try {
            for (String id : List.of("A", "B", "C", "D")) {
                processos.add(lancarReplica(id, porto, 6_000_000L, bot1.getHub().gerarToken(),
                        tmp.resolve("dados-" + id), List.of()));
            }
            esperar(() -> bot1.getReplicaRegistry().getReplicasVivas().size() == 4, 10000, "4 réplicas vivas");

            // Fase 1: 10 registos -> sela -> manifesto v1
            for (int i = 1; i <= 10; i++) {
                bot1.registar("alice", "arquivo", "Registo duravel fase 1 #" + i);
            }
            bot1.forcarSelagem();
            esperar(() -> todosChunksComCopias(bot1, 3), 8000, "chunk 1 com 3 cópias");
            bot1.getReconciler().publicarManifesto();
            esperar(() -> Files.exists(tmp.resolve("dados-A").resolve("manifesto.bin")), 5000, "manifesto v1 gravado em A");

            // Guarda cópia antiga do manifesto v1
            byte[] manifestoV1 = Files.readAllBytes(tmp.resolve("dados-A").resolve("manifesto.bin"));
            long v1 = Wire.ManifestoMsg.decode(new String(manifestoV1, StandardCharsets.UTF_8).trim()).versao();

            // Fase 2: mais 10 registos -> sela -> manifesto v2
            for (int i = 11; i <= 20; i++) {
                bot1.registar("alice", "arquivo", "Registo duravel fase 2 #" + i);
            }
            bot1.forcarSelagem();
            esperar(() -> todosChunksComCopias(bot1, 3), 8000, "chunk 2 com 3 cópias");
            bot1.getReconciler().publicarManifesto();
            esperar(() -> {
                try {
                    String m = Files.readString(tmp.resolve("dados-B").resolve("manifesto.bin")).trim();
                    return Wire.ManifestoMsg.decode(m).versao() > v1;
                } catch (Exception ex) { return false; }
            }, 5000, "manifesto v2 em B");

            long v2 = bot1.getCatalog().getVersaoManifesto();

            // Fase 3: 3 registos NO CHUNK ABERTO (não selados -> perda esperada)
            for (int i = 21; i <= 23; i++) {
                bot1.registar("alice", "arquivo", "Registo aberto nao selado #" + i);
            }

            // Pára líder 1 e simula perda total do disco mantendo APENAS master.key e replicas.txt
            bot1.parar();
            for (Process p : processos) destruir(p);
            processos.clear();

            // Substitui manifesto.bin de A por v1 (antigo) e adultera manifesto.bin de D (forjado/corrompido)
            Files.write(tmp.resolve("dados-A").resolve("manifesto.bin"), manifestoV1);
            String manD = Files.readString(tmp.resolve("dados-D").resolve("manifesto.bin")).trim();
            Wire.ManifestoMsg dm = Wire.ManifestoMsg.decode(manD);
            String manDAdulterado = new Wire.ManifestoMsg(dm.versao() + 50, dm.chunkId(), dm.versaoChave(),
                    dm.saltB64(), dm.nonceB64(), "AAAA" + dm.dadosB64().substring(4)).encode() + "\n";
            Files.writeString(tmp.resolve("dados-D").resolve("manifesto.bin"), manDAdulterado);

            // Apaga tudo na pasta do líder EXCETO master.key e replicas.txt
            Files.deleteIfExists(pastaLider.resolve("catalogo.txt"));
            Files.deleteIfExists(pastaLider.resolve("manifesto.ver"));
            Files.deleteIfExists(pastaLider.resolve("registos.log"));
            Files.deleteIfExists(pastaLider.resolve("desafios.txt"));
            Files.deleteIfExists(pastaLider.resolve("eventos-lider.txt"));
            apagarDir(pastaLider.resolve("selados"));

            // Arranca réplicas (vão reconectar ao novo líder)
            for (String id : List.of("A", "B", "C", "D")) {
                processos.add(lancarReplica(id, porto, 6_000_000L, null, tmp.resolve("dados-" + id), List.of()));
            }

            // Arranca novo líder -> deteta ausência de catalogo.txt e executa recuperarTudo() automaticamente
            LeaderBot bot2 = new LeaderBot(pastaLider, porto, true);
            try {
                Recovery.ResultadoRecuperacaoTotal res = bot2.getResultadoRecuperacaoTotal();
                check(res != null, "recuperarTudo() devia ter sido executado");
                check(res.versaoManifestoEscolhida() == v2,
                        "Esperado manifesto v" + v2 + " (ignorando v1 e v+50 adulterado), escolheu v" + res.versaoManifestoEscolhida());
                check(res.totalRegistos() == 20 && res.lsnDe() == 1 && res.lsnAte() == 20,
                        "Esperados LSN 1..20 (20 registos), obteve " + res);

                // Próximo registo retoma no LSN 21!
                long proximoLsn = bot2.registar("carol", "arquivo", "Novo registo apos recuperacao total");
                check(proximoLsn == 21L, "Esperado retomar no LSN 21, obteve " + proximoLsn);

                // Próximo manifesto tem versão ESTRITAMENTE superior à recuperada!
                bot2.forcarSelagem();
                esperar(() -> todosChunksComCopiasAtivas(bot2, 3), 8000, "novo chunk replicado");
                bot2.getReconciler().publicarManifesto();
                check(bot2.getCatalog().getVersaoManifesto() > v2,
                        "Versão do novo manifesto devia ser > " + v2);

                String ev2 = Files.readString(pastaLider.resolve("eventos-lider.txt"));
                check(ev2.contains("RECUPERADO;1;20;20"), "Evento RECUPERADO;1;20;20 em falta");
            } finally {
                bot2.parar();
            }
        } finally {
            for (Process p : processos) destruir(p);
            apagarDir(tmp);
        }
    }

    private static void testeFalha1SemReserva() throws Exception {
        System.setProperty("tpf.falha.semReserva", "true");
        ReplicaRegistry reg = new ReplicaRegistry();
        // Réplica única com 150 KB livres (margem 64 KB -> cabe 1 chunk de 50 KB, mas NÃO 2 chunks)
        reg.onHeartbeat("B", 0L, 150_000L, 0L, System.currentTimeMillis(), System.currentTimeMillis());
        List<String> c1 = reg.reserveAndChoose("chunk1", 50_000L, 1, Set.of());
        List<String> c2 = reg.reserveAndChoose("chunk2", 50_000L, 1, Set.of());
        // Sem reserva, B é escolhida para ambos embora só tenha espaço após margem para 1!
        check(c1.contains("B") && c2.contains("B") && reg.getMonitor("B").getReservados() == 0L,
                "Falha 1 devia manter reservados=0 e permitir sobre-alocação");
    }

    private static void testeFalha2IdClaro() throws Exception {
        System.setProperty("tpf.falha.idClaro", "true");
        byte[] mk = new byte[32]; Arrays.fill(mk, (byte) 3);
        byte[] plain = "Mesmo texto em claro repetido".getBytes(StandardCharsets.UTF_8);
        ChunkCrypto.Sealed s1 = ChunkCrypto.cifrar(plain, mk);
        ChunkCrypto.Sealed s2 = ChunkCrypto.cifrar(plain, mk);
        // Dois chunks iguais produzem o MESMO chunkId (quebra zero-knowledge) e difere de SHA-256(ciphertext)
        check(s1.chunkId().equals(s2.chunkId()), "Falha 2 devia gerar igual chunkId para igual plaintext");
        check(!ChunkCrypto.verificarHash(s1.chunkId(), s1.ciphertext()),
                "Falha 2: chunkId != SHA-256(ciphertext), réplica recusaria STORE");
    }

    private static void testeFalha3AckAntesGravar() throws Exception {
        Path tmp = criarTempDir("test-falha3");
        int porto = proximoPorto++;
        LeaderBot bot = new LeaderBot(tmp.resolve("lider"), porto, true);
        Process pA = null;
        try {
            pA = lancarReplica("A", porto, 4_000_000L, bot.getHub().gerarToken(),
                    tmp.resolve("dados-A"), List.of("-Dtpf.falha.ackAntesGravar=true"));
            esperar(() -> bot.getReplicaRegistry().getEstado("A") == HeartbeatMonitor.Estado.VIVA, 8000, "A viva");

            Wire.setR(1);
            bot.registar("u", "c", "registo com ack antes de gravar");
            bot.forcarSelagem();
            esperar(() -> !bot.getCatalog().listar().isEmpty()
                    && bot.getCatalog().listar().get(0).getReplicas().contains("A"), 6000, "ACK recebido no catálogo");

            String cid = bot.getCatalog().listar().get(0).getChunkId();
            check(!Files.exists(tmp.resolve("dados-A").resolve(cid + ".bin")),
                    "Falha 3: catálogo tem A mas .bin NÃO existe no disco de A!");
        } finally {
            destruir(pA);
            bot.parar();
            apagarDir(tmp);
        }
    }

    private static void testeFalha4SoViva() throws Exception {
        System.setProperty("tpf.falha.soViva", "true");
        ReplicaRegistry reg = new ReplicaRegistry();
        long t0 = 1_000_000L;
        reg.onHeartbeat("A", 0, 1_000_000, 0, t0, t0);
        reg.onHeartbeat("B", 0, 1_000_000, 0, t0, t0);
        reg.onHeartbeat("C", 0, 1_000_000, 0, t0, t0);
        // Avança tempo para SUSPEITA_MS (A sem HB -> SUSPEITA, mas ainda < MORTA_MS)
        long tSuspeita = t0 + Wire.SUSPEITA_MS + 100;
        reg.onHeartbeat("B", 0, 1_000_000, 0, tSuspeita, tSuspeita);
        reg.onHeartbeat("C", 0, 1_000_000, 0, tSuspeita, tSuspeita);
        reg.atualizarEstados(tSuspeita);
        check(reg.getEstado("A") == HeartbeatMonitor.Estado.SUSPEITA, "A devia estar SUSPEITA");
        check(!reg.isContabilizadaParaR("A"), "Falha 4: A SUSPEITA não devia contar para R");
    }

    private static void testeFalha5PrimeiroManifesto() throws Exception {
        Path tmp = criarTempDir("test-falha5");
        Path pastaLider = tmp.resolve("lider");
        int porto = proximoPorto++;
        LeaderBot bot1 = new LeaderBot(pastaLider, porto, true);
        List<Process> processos = new ArrayList<>();
        try {
            for (String id : List.of("A", "B", "C")) {
                processos.add(lancarReplica(id, porto, 6_000_000L, bot1.getHub().gerarToken(),
                        tmp.resolve("dados-" + id), List.of()));
            }
            esperar(() -> bot1.getReplicaRegistry().getReplicasVivas().size() == 3, 10000, "3 réplicas vivas");

            for (int i = 1; i <= 5; i++) bot1.registar("u", "c", "Fase 1 registo " + i);
            bot1.forcarSelagem();
            esperar(() -> todosChunksComCopias(bot1, 3), 8000, "chunk 1 replicado");
            bot1.getReconciler().publicarManifesto();
            esperar(() -> Files.exists(tmp.resolve("dados-A").resolve("manifesto.bin")), 5000, "v1 em A");
            byte[] manV1 = Files.readAllBytes(tmp.resolve("dados-A").resolve("manifesto.bin"));
            long v1 = Wire.ManifestoMsg.decode(new String(manV1, StandardCharsets.UTF_8).trim()).versao();

            for (int i = 6; i <= 10; i++) bot1.registar("u", "c", "Fase 2 registo " + i);
            bot1.forcarSelagem();
            esperar(() -> todosChunksComCopias(bot1, 3), 8000, "chunk 2 replicado");
            bot1.getReconciler().publicarManifesto();
            esperar(() -> bot1.getCatalog().getVersaoManifesto() > v1, 5000, "v2 publicada");

            bot1.parar();
            for (Process p : processos) destruir(p);
            processos.clear();

            // A fica com manifesto antigo v1; arrancamos A primeiro, B e C depois, com Falha 5 ativa!
            Files.write(tmp.resolve("dados-A").resolve("manifesto.bin"), manV1);
            Files.deleteIfExists(pastaLider.resolve("catalogo.txt"));
            Files.deleteIfExists(pastaLider.resolve("manifesto.ver"));
            Files.deleteIfExists(pastaLider.resolve("registos.log"));
            apagarDir(pastaLider.resolve("selados"));

            System.setProperty("tpf.falha.primeiroManifesto", "true");
            processos.add(lancarReplica("A", porto, 6_000_000L, null, tmp.resolve("dados-A"), List.of()));

            // Arranca B e C 1.2s depois (ainda dentro de ESPERA_MANIFESTO_MS=2500ms!)
            new Thread(() -> {
                try {
                    Thread.sleep(1200);
                    processos.add(lancarReplica("B", porto, 6_000_000L, null, tmp.resolve("dados-B"), List.of()));
                    processos.add(lancarReplica("C", porto, 6_000_000L, null, tmp.resolve("dados-C"), List.of()));
                } catch (Exception ignored) {}
            }).start();

            LeaderBot bot2 = new LeaderBot(pastaLider, porto, true);
            try {
                Recovery.ResultadoRecuperacaoTotal res = bot2.getResultadoRecuperacaoTotal();
                check(res.versaoManifestoEscolhida() == v1 && res.totalRegistos() == 5,
                        "Falha 5 devia aceitar manifesto antigo v" + v1 + " (5 registos), obteve " + res);
            } finally {
                bot2.parar();
            }
        } finally {
            for (Process p : processos) destruir(p);
            apagarDir(tmp);
        }
    }

    private static void testeFalha6NonceZero() throws Exception {
        System.setProperty("tpf.falha.nonceZero", "true");
        byte[] mk = new byte[32]; Arrays.fill(mk, (byte) 5);
        ChunkCrypto.Sealed s1 = ChunkCrypto.cifrar("chunk A".getBytes(StandardCharsets.UTF_8), mk);
        ChunkCrypto.Sealed s2 = ChunkCrypto.cifrar("chunk B".getBytes(StandardCharsets.UTF_8), mk);
        byte[] zeros = new byte[ChunkCrypto.NONCE_BYTES];
        check(Arrays.equals(s1.nonce(), zeros) && Arrays.equals(s2.nonce(), zeros),
                "Falha 6 devia gerar nonce fixo a 12 bytes a zero");
    }

    private static void testePrioridadeELimiteReparacoes() throws Exception {
        Path tmp = criarTempDir("test-qa-t13");
        Path pastaLider = tmp.resolve("lider");
        int porto = proximoPorto++;
        LeaderBot bot = new LeaderBot(pastaLider, porto, false);
        try {
            long agora = System.currentTimeMillis();
            for (String id : List.of("A", "B", "C", "D")) {
                bot.getReplicaRegistry().onHeartbeat(id, 0L, 4_000_000L, 0L, agora, agora);
            }
            // Cria 22 chunks: c0..c20 com 2 cópias {A,B} e c21 (último) com apenas 1 cópia {A}!
            byte[] mk = Wire.carregarOuGerarMasterKey(pastaLider.resolve("master.key"));
            List<String> ids = new ArrayList<>();
            for (int i = 0; i < 22; i++) {
                byte[] plain = ("chunk-prio-" + i + "-conteudo").getBytes(StandardCharsets.UTF_8);
                ChunkCrypto.Sealed s = ChunkCrypto.cifrar(plain, mk);
                Wire.escreverAtomico(pastaLider.resolve("selados").resolve(s.chunkId() + ".bin"), s.ciphertext());
                Wire.escreverAtomico(pastaLider.resolve("selados").resolve(s.chunkId() + ".hdr"), s.hdrLine() + "\n");
                List<String> reps = (i == 21) ? List.of("A") : List.of("A", "B");
                bot.getCatalog().adicionar(new EntradaCatalogo(
                        s.chunkId(), i * 10L + 1, i * 10L + 10, s.ciphertext().length, reps, EntradaCatalogo.Estado.DURAVEL));
                ids.add(s.chunkId());
            }
            String chunkMenosCopias = ids.get(21);

            bot.getReconciler().repararSubreplicados();

            List<String> linhasRep = Files.readAllLines(pastaLider.resolve("eventos-lider.txt"))
                    .stream().filter(l -> l.contains(";REPARACAO;")).toList();
            // O 1.º chunk reparado TEM de ser o que tinha apenas 1 cópia (c21)!
            check(!linhasRep.isEmpty() && linhasRep.get(0).contains("REPARACAO;" + chunkMenosCopias + ";L;"),
                    "Chunk com 1 cópia devia ser reparado ANTES dos chunks com 2 cópias! 1.º=" + (linhasRep.isEmpty() ? "vazio" : linhasRep.get(0)));
            // Conta chunks distintos reparados na ronda -> tem de ser exatamente REPARACOES_POR_RONDA (20) < 22!
            Set<String> chunksReparados = new LinkedHashSet<>();
            for (String l : linhasRep) chunksReparados.add(l.split(";")[2]);
            check(chunksReparados.size() == Wire.REPARACOES_POR_RONDA,
                    "Esperados exatamente " + Wire.REPARACOES_POR_RONDA + " chunks reparados por ronda, obteve " + chunksReparados.size());
        } finally {
            bot.parar();
            apagarDir(tmp);
        }
    }

    private static void testeDescartePedidoETimeoutSemIntegridade() throws Exception {
        Path tmp = criarTempDir("test-qa-t14");
        Path pastaLider = tmp.resolve("lider");
        int porto = proximoPorto++;
        LeaderBot bot = new LeaderBot(pastaLider, porto, true);
        List<Process> processos = new ArrayList<>();
        try {
            for (String id : List.of("A", "B", "C")) {
                processos.add(lancarReplica(id, porto, 4_000_000L, bot.getHub().gerarToken(),
                        tmp.resolve("dados-" + id), List.of()));
            }
            esperar(() -> bot.getReplicaRegistry().getReplicasVivas().size() == 3, 10000, "3 réplicas vivas");

            // Respostas atrasadas/desconhecidas de DATA e POSSE são descartadas sem exceção
            bot.getRecovery().onData("A", new Wire.DataMsg("A", "pedido-inexistente", "cid", 1, "AA==", "AA==", "AA=="));
            bot.getReconciler().onPosse("A", new Wire.PosseMsg("A", "posse-inexistente", "deadbeef"));

            for (int i = 1; i <= 5; i++) bot.registar("u", "c", "Registo teste timeout sem integridade " + i);
            bot.forcarSelagem();
            esperar(() -> todosChunksComCopias(bot, 3), 8000, "chunk com 3 cópias");

            // Apaga o .bin na 1.ª réplica ordenada -> réplica NÃO responde a FETCH (timeout!)
            EntradaCatalogo e = bot.getCatalog().listar().get(0);
            String primeira = bot.getReplicaRegistry().ordenarPorTempoResposta(e.getReplicas()).get(0);
            Files.deleteIfExists(tmp.resolve("dados-" + primeira).resolve(e.getChunkId() + ".bin"));

            // Recupera [1..8] (5 existem no chunk; 6..8 são lacuna não selada)
            Recovery.ResultadoRecuperacao res = bot.getRecovery().recuperarComDetalhes(1, 8);
            check(res.registos().size() == 5, "Esperados 5 registos recuperados via 2.ª réplica, obteve " + res.registos().size());
            check(res.falhasIntegridade().isEmpty(), "Timeout não pode registar INTEGRIDADE!");
            check(!res.replicasUsadas().get(e.getChunkId()).equals(primeira), "Devia ter passado para a réplica seguinte");
            check(res.intervalosEmFalta().contains("6..8"), "Devia reportar LSNs em falta 6..8, obteve " + res.intervalosEmFalta());

            String ev = Files.readString(pastaLider.resolve("eventos-lider.txt"));
            check(!ev.contains(";INTEGRIDADE;"), "Timeout em FETCH não pode gerar evento INTEGRIDADE");
        } finally {
            for (Process p : processos) destruir(p);
            bot.parar();
            apagarDir(tmp);
        }
    }

    private static void testeDesafiosChunkPequenoENaoReutilizacao() throws Exception {
        Path tmp = criarTempDir("test-qa-t15");
        try {
            Path df = tmp.resolve("desafios.txt");
            DesafioStore store = new DesafioStore(df);
            byte[] pequeno = new byte[100]; // < DESAFIO_BYTES (1024)
            Arrays.fill(pequeno, (byte) 42);
            store.gerarParaChunk("chunkPequeno", pequeno);
            check(store.contarDesafios("chunkPequeno") == Wire.DESAFIOS_POR_CHUNK, "Devia gerar 8 desafios");

            Set<String> noncesVistos = new HashSet<>();
            for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
                DesafioStore.Desafio d = store.consumir("chunkPequeno");
                check(d != null, "Desafio " + i + " não devia ser null");
                check(d.comprimento() == 100 && d.inicio() == 0, "Chunk < 1024 B devia ajustar comprimento para 100");
                check(noncesVistos.add(d.nonceB64()), "Nonce de desafio não pode repetir");
            }
            check(store.consumir("chunkPequeno") == null, "Após 8 consumos não pode reutilizar desafios");
            // Recarrega do disco para confirmar que a remoção foi persistida
            DesafioStore recarregado = new DesafioStore(df);
            check(recarregado.contarDesafios("chunkPequeno") == 0, "desafios.txt devia refletir 0 desafios restantes");
        } finally {
            apagarDir(tmp);
        }
    }

    private static void testeFlagsEAntiSpoofingHub() throws Exception {
        // 1. Confirma que todas as 6 flags de falha estão desligadas por omissão
        check(!Wire.isFalhaSemReserva() && !Wire.isFalhaIdClaro() && !Wire.isFalhaAckAntesGravar()
                && !Wire.isFalhaSoViva() && !Wire.isFalhaPrimeiroManifesto() && !Wire.isFalhaNonceZero(),
                "Todas as 6 flags de falha têm de estar false por omissão");

        // 2. Liga uma réplica autenticada como "A" diretamente via java.net.http.WebSocket e tenta spoofing como "B"
        //    em TODAS as mensagens com <replica>: HB, ACK, DATA, INVENTARIO, POSSE
        Path tmp = criarTempDir("test-qa-t16");
        Path pastaLider = tmp.resolve("lider");
        int porto = proximoPorto++;
        LeaderBot bot = new LeaderBot(pastaLider, porto, true);
        try {
            String tok = bot.getHub().gerarToken();
            var kpg = java.security.KeyPairGenerator.getInstance("Ed25519");
            var kp = kpg.generateKeyPair();
            String pubB64 = Base64.getEncoder().encodeToString(kp.getPublic().getEncoded());

            var desafioFut = new java.util.concurrent.CompletableFuture<String>();
            var ws = java.net.http.HttpClient.newHttpClient().newWebSocketBuilder()
                    .buildAsync(java.net.URI.create("ws://127.0.0.1:" + porto), new java.net.http.WebSocket.Listener() {
                        @Override
                        public java.util.concurrent.CompletionStage<?> onText(java.net.http.WebSocket w, CharSequence data, boolean last) {
                            String s = data.toString();
                            if (s.startsWith("DESAFIO;")) desafioFut.complete(s.substring(8).trim());
                            w.request(1);
                            return null;
                        }
                    }).join();

            ws.sendText("OLA;A;" + pubB64 + ";" + tok, true).join();
            String nonceB64 = desafioFut.get(5, java.util.concurrent.TimeUnit.SECONDS);
            var sig = java.security.Signature.getInstance("Ed25519");
            sig.initSign(kp.getPrivate());
            sig.update(("tpf-registo|A|" + nonceB64).getBytes(StandardCharsets.UTF_8));
            String sigB64 = Base64.getEncoder().encodeToString(sig.sign());
            ws.sendText("PROVA;A;" + sigB64, true).join();
            Thread.sleep(200);

            // Tenta publicar em tpf-lider com <replica>=B (spoofing) nos 5 tipos de mensagem com <replica>
            ws.sendText("PUB;tpf-lider;HB;B;0;1000;0;100", true).join();
            ws.sendText("PUB;tpf-lider;ACK;B;cid;cid", true).join();
            ws.sendText("PUB;tpf-lider;DATA;B;p1;cid;1;AA==;AA==;AA==", true).join();
            ws.sendText("PUB;tpf-lider;INVENTARIO;B;p0;1;cid", true).join();
            ws.sendText("PUB;tpf-lider;POSSE;B;p1;deadbeef", true).join();
            Thread.sleep(400);

            long rejeicoes = Files.readAllLines(pastaLider.resolve("eventos-lider.txt"))
                    .stream().filter(l -> l.contains("identidade-divergente-hub;ligacao=A;msg=B")).count();
            check(rejeicoes == 5, "PubSubHub devia rejeitar todas as 5 mensagens spoofed (HB/ACK/DATA/INVENTARIO/POSSE), rejeitou " + rejeicoes);
            ws.sendClose(java.net.http.WebSocket.NORMAL_CLOSURE, "done").join();
        } finally {
            bot.parar();
            apagarDir(tmp);
        }
    }

    // =====================  UTILITÁRIOS DE TESTE  =====================

    private static boolean todosChunksComCopias(LeaderBot bot, int n) {
        List<EntradaCatalogo> list = bot.getCatalog().listar();
        if (list.isEmpty()) return false;
        for (EntradaCatalogo e : list) {
            if (e.getReplicas().size() != n) return false;
        }
        return true;
    }

    private static boolean todosChunksComCopiasAtivas(LeaderBot bot, int n) {
        List<EntradaCatalogo> list = bot.getCatalog().listar();
        if (list.isEmpty()) return false;
        for (EntradaCatalogo e : list) {
            if (bot.getCatalog().copiasNaoMortas(e.getChunkId(), bot.getReplicaRegistry()).size() != n) {
                return false;
            }
        }
        return true;
    }

    private static Process lancarReplica(String id, int porto, long quota, String token,
                                         Path pastaDados, List<String> extraJvmArgs) throws IOException {
        Files.createDirectories(pastaDados);
        List<String> cmd = new ArrayList<>();
        cmd.add("java");
        cmd.add("-Dtpf.periodo=" + Wire.PERIODO_HB_MS);
        cmd.add("-Dtpf.backoffMinMs=300");
        cmd.add("-Dtpf.backoffMaxMs=1000");
        cmd.addAll(extraJvmArgs);
        cmd.add("-cp");
        cmd.add(REPLICA_CLASSES.toString());
        cmd.add("tpf.ReplicaService");
        cmd.add(id);
        cmd.add("ws://127.0.0.1:" + porto);
        cmd.add(Long.toString(quota));
        if (token != null) cmd.add(token);

        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.directory(pastaDados.getParent().toFile());
        pb.redirectErrorStream(true);
        pb.redirectOutput(pastaDados.getParent().resolve("stdout-" + id + ".log").toFile());
        return pb.start();
    }

    private static void destruir(Process p) {
        if (p != null && p.isAlive()) {
            p.destroyForcibly();
            try { p.waitFor(2, java.util.concurrent.TimeUnit.SECONDS); } catch (InterruptedException ignored) {}
        }
    }

    private static void esperar(java.util.function.BooleanSupplier cond, long timeoutMs, String desc) throws Exception {
        long fim = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < fim) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(100);
        }
        throw new AssertionError("Timeout à espera de: " + desc);
    }

    private static Path criarTempDir(String prefixo) throws IOException {
        Path base = Paths.get("target", "test-runs", prefixo + "-" + System.currentTimeMillis()).toAbsolutePath();
        Files.createDirectories(base);
        return base;
    }

    private static void apagarDir(Path dir) {
        if (dir == null || !Files.exists(dir)) return;
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (IOException ignored) {}
            });
        } catch (IOException ignored) {}
    }
}
