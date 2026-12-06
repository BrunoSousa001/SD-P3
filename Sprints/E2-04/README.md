# TPF · Sprint E2-04 — Manutenção da Replicação, Manifesto e Recuperação

Este diretório contém a implementação completa do **Sprint E2-04** do arquivo distribuído *zero-knowledge*, organizada em dois projetos Maven (Java 17):

- **`tpf-lider`** (`tpf-lider-e2-4`): `LeaderBot`, `PubSubHub`, `ChunkCrypto`, `Chunk`, `Registo`, `Placement`, `HeartbeatMonitor`, `ReplicaRegistry`, `Catalog`, `EntradaCatalogo`, `DesafioStore`, `Reconciler`, `Recovery`, `ArquivoCheck`, `Wire` e a suite automatizada `TestSuiteE204`.
- **`tpf-replica`**: `ReplicaService` e `Wire` (JDK 17 puro, sem dependências externas).
- **`experiencias/`**: scripts PowerShell reproduzíveis (`common.ps1`, `run-all.ps1`) para os ensaios **11(a)–11(f)** e **Falhas Injetadas 1–6**, com geração automática de `falhas.txt` e validação via `ArquivoCheck`.

---

## 1. Parâmetros do Protocolo (`Wire`) e Justificação de `MANIFESTO_MS`

Todos os parâmetros são configuráveis via propriedades de sistema `-Dtpf.*`:

| Constante | Valor por omissão | Propriedade `-Dtpf.*` | Descrição |
| --- | --- | --- | --- |
| `R` | `3` (mutável via `/config r <n>`) | `tpf.r` | Fator de replicação alvo |
| `W_MIN` | `2` | `tpf.w` / `tpf.wMin` | Mínimo de `ACK` válidos para `DURAVEL` |
| `ALFA` | `1.0` | `tpf.alfa` | Expoente do peso do espaço livre em `Placement` |
| `PERIODO_HB_MS` | `2000` | `tpf.periodo` / `tpf.periodoHbMs` | Período de envio de `HB` pelas réplicas |
| `SUSPEITA_MS` | `6000` (`3 × PERIODO_HB_MS`) | `tpf.suspeita` / `tpf.suspeitaMs` | Limiar para transição `VIVA -> SUSPEITA` |
| `MORTA_MS` | `30000` | `tpf.morta` / `tpf.mortaMs` | Limiar para transição `SUSPEITA -> MORTA` |
| `SELAGEM_MS` | `5000` | `tpf.selagem` / `tpf.selagemMs` | Tempo máximo de espera de um chunk aberto |
| `ACK_TIMEOUT_MS` | `4000` | `tpf.ackTimeout` / `tpf.ackTimeoutMs` | Timeout para `ACK`, `DATA` e `POSSE` |
| `CHUNK_MAX_BYTES` | `65536` | `tpf.chunkMax` / `tpf.chunkMaxBytes` | Tamanho máximo estimado por chunk (64 KB) |
| `PAD_BYTES` | `4096` | `tpf.pad` / `tpf.padBytes` | Alinhamento de padding (chunks e manifestos) |
| `MARGEM_BYTES` | `65536` | `tpf.margem` / `tpf.margemBytes` | Folga mínima de espaço livre exigida por réplica |
| `RECONCILIACAO_MS` | `5000` | `tpf.reconciliacao` | Período de execução do `Reconciler` |
| **`MANIFESTO_MS`** | **`30000`** | `tpf.manifesto` | Intervalo de publicação periódica do manifesto |
| `ESPERA_MANIFESTO_MS` | `10000` | `tpf.esperaManifesto` | Janela de recolha de manifestos em `recuperarTudo()` |
| `REPARACOES_POR_RONDA` | `20` | `tpf.reparacoes` | Máximo de chunks reparados por ronda |
| `DESAFIOS_POR_CHUNK` | `8` | — | Desafios de posse pré-calculados na selagem |
| `DESAFIO_BYTES` | `1024` | — | Comprimento alvo (bytes) de cada desafio de posse |

### Justificação da escolha `MANIFESTO_MS = 30000 ms` (30 s)

O reconciliador publica o manifesto **imediatamente** no final da ronda (`RECONCILIACAO_MS = 5 s`) **sempre que o catálogo sofreu qualquer alteração** (*flag* `alteradoDesdeUltimoManifesto` em `Catalog`). Consequentemente, em períodos de atividade normal (novos chunks, reparações, remoção de excesso ou falhas de posse), o manifesto é disseminado às réplicas vivas com uma latência máxima de 5 s.

O parâmetro `MANIFESTO_MS` atua portanto exclusivamente como um mecanismo periódico de *anti-entropy* quando **não há alterações no catálogo** (por exemplo, para atualizar uma réplica que esteve desligada e regressou entretanto com um manifesto mais antigo). O valor **30 000 ms (30 s)** — igual a `MORTA_MS` e a 6 rondas do reconciliador — oferece um equilíbrio adequado:
- evita cifrar e difundir manifestos redundantes a cada 5 s quando o sistema está ocioso;
- garante que qualquer réplica que regresse converge rapidamente para a versão mais recente do manifesto (em no máximo 30 s), minimizando o risco de só existirem versões antigas em caso de perda do disco do líder.

---

## 2. Protocolo de Mensagens e Formato do Manifesto

### 2.1. Novas Mensagens (`Wire`)

Todas as mensagens são texto UTF-8 com campos separados por `;` e bytes binários em Base64, com `encode()` e `decode(String)` em `Wire` (partilhado por `tpf-lider` e `tpf-replica`):

```text
FETCH;<pedido>;<chunkId>                                             líder -> tpf-r-<id>
DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados> réplica -> tpf-lider
DELETE;<chunkId>                                                     líder -> tpf-r-<id>
MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>    líder -> tpf-r-<id> | réplica -> tpf-lider
MANIFESTO?;<pedido>                                                  líder -> tpf-ctl
INVENTARIO?;<pedido>                                                 líder -> tpf-r-<id> | tpf-ctl
INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...            réplica -> tpf-lider
POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>             líder -> tpf-r-<id>
POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>                    réplica -> tpf-lider
```

Adicionalmente, o `HB` transporta a versão do manifesto guardada na réplica e o instante de envio (`HB;<replica>;<usados>;<quota>;<versaoManifesto>;<tsEnvio>`). O `PubSubHub` valida em todas as mensagens recebidas em `tpf-lider` que transportam `<replica>` (`HB`, `ACK`, `DATA`, `INVENTARIO`, `POSSE`) se o campo coincide exatamente com a identidade autenticada via Ed25519 da ligação WebSocket, rejeitando imediatamente qualquer tentativa de *spoofing*.

### 2.2. Formato do Manifesto (`Catalog.paraManifesto` / `Catalog.deManifesto`)

Antes da cifra com `ChunkCrypto` (mesmo HKDF-SHA256, AES-256-GCM e `aad` dos chunks), o catálogo é serializado no seguinte formato binário com padding até múltiplo de `PAD_BYTES = 4096`:

```text
[ 4 bytes big-endian: comprimento N do payload UTF-8 ]
[ N bytes UTF-8:
    TPF-MANIFESTO;1;<versaoManifesto>\n
    <chunkId>;<lsnDe>;<lsnAte>;<tamanho>;<replica1>,<replica2>,...;<SELADO|DURAVEL>\n
    ... (uma linha por entrada do catálogo)
]
[ padding de 0x00 até (4 + N + padding) % PAD_BYTES == 0 ]
```

- A versão crescente é persistida atomicamente pelo líder em `manifesto.ver` e também autenticada dentro do payload cifrado (`TPF-MANIFESTO;1;<versao>`), garantindo que nenhuma réplica consegue alterar o número de versão no cabeçalho da mensagem `MANIFESTO` sem invalidar a correspondência com a versão autenticada no texto em claro.
- Após `recuperarTudo()`, `Catalog.aplicarManifestoRecuperado()` fixa `versaoManifesto = versaoRecuperada`, garantindo que o manifesto seguinte tem versão estritamente superior (`versaoRecuperada + 1`).
- Nas réplicas, o manifesto cifrado é guardado atomicamente em `dados-<id>/manifesto.bin` (`.tmp` + `ATOMIC_MOVE`) apenas se `versao > versaoAtual`, excluindo `manifesto.bin` da contagem de chunks e de `usados`.

---

## 3. Como Compilar, Testar e Executar

### 3.1. Compilar ambos os projetos

```powershell
# Líder
cd Sprints\E2-04\tpf-lider
java "-Dmaven.multiModuleProjectDirectory=$PWD" -cp ".mvn\wrapper\maven-wrapper.jar" org.apache.maven.wrapper.MavenWrapperMain test-compile dependency:build-classpath "-Dmdep.outputFile=target/cp.txt"

# Réplica
cd ..\tpf-replica
java "-Dmaven.multiModuleProjectDirectory=$PWD" -cp ".mvn\wrapper\maven-wrapper.jar" org.apache.maven.wrapper.MavenWrapperMain compile
```

### 3.2. Executar a suite automatizada (12 critérios de aceitação + 6 falhas injetadas)

```powershell
cd Sprints\E2-04\tpf-lider
$cp = (Get-Content "target\cp.txt" -Raw).Trim() + ";target\classes;target\test-classes"
java "-Dtpf.periodo=400" "-Dtpf.suspeita=1200" "-Dtpf.morta=2500" "-Dtpf.reconciliacao=800" "-Dtpf.ackTimeout=1500" "-Dtpf.esperaManifesto=2500" "-Dtpf.manifesto=5000" "-Dtpf.selagem=500" -cp $cp tpf.TestSuiteE204
```

### 3.3. Executar no Discord e lançar réplicas

```powershell
# Líder (bot Discord) — requer BOT_TOKEN no .env, variável de ambiente ou -Dtoken=...
cd Sprints\E2-04\tpf-lider
.\run.ps1

# Réplicas (após gerar tokens com /replica-token no Discord)
cd Sprints\E2-04\tpf-replica
.\run.ps1 A ws://localhost:8765 8388608 <TOKEN_A>
.\run.ps1 B ws://localhost:8765 2097152 <TOKEN_B>
.\run.ps1 C ws://localhost:8765 4194304 <TOKEN_C>
.\run.ps1 D ws://localhost:8765 6291456 <TOKEN_D>
```

### 3.4. Executar as experiências 11(a)–11(f), Falhas 1–6 e `ArquivoCheck`

```powershell
cd Sprints\E2-04\experiencias
powershell -ExecutionPolicy Bypass -File .\run-all.ps1 -Only "ALL"
# Ou ensaios específicos: -Only "11a", "11b", "11c", "11d", "11e", "11f", "falhas"

# Análise offline com ArquivoCheck:
cd ..\tpf-lider
$cp = (Get-Content "target\cp.txt" -Raw).Trim() + ";target\classes"
java "-Dtpf.r=3" -cp $cp tpf.ArquivoCheck <pastaLider> <pastaReplicaA> <pastaReplicaB> <pastaReplicaC> <pastaReplicaD> [falhas.txt]
```

### 3.5. Propriedades das 6 Falhas Injetadas

| Falha | Propriedade JVM | Efeito |
| --- | --- | --- |
| Falha 1 | `-Dtpf.falha.semReserva=true` | Desativa reserva de espaço em voo (`reservados` sempre `0`) |
| Falha 2 | `-Dtpf.falha.idClaro=true` | Calcula `chunkId = SHA-256(plaintext)` em vez de `SHA-256(ciphertext)` |
| Falha 3 | `-Dtpf.falha.ackAntesGravar=true` (e opcional `-Dtpf.falha.ackAntesGravarHalt=true`) | Réplica envia `ACK` antes de gravar e termina imediatamente |
| Falha 4 | `-Dtpf.falha.soViva=true` | Reconciliador conta apenas réplicas `VIVA` (exclui `SUSPEITA`) |
| Falha 5 | `-Dtpf.falha.primeiroManifesto=true` | `recuperarTudo()` aceita o primeiro manifesto válido recebido |
| Falha 6 | `-Dtpf.falha.nonceZero=true` | Usa `nonce` fixo de 12 bytes a zero em todos os chunks |

---

## 4. Secção 10 — Concorrência e Sincronização

No líder coexistem **quatro fontes de concorrência** sobre o catálogo e o registo de réplicas:
1. **Reconciliador (`Reconciler`)**: thread dedicada (`tpf-reconciler`) num `ScheduledExecutorService` próprio, que executa `ronda()` a cada `RECONCILIACAO_MS`.
2. **Threads do `PubSubHub` (`WebSocketServer`)**: processam mensagens recebidas em `tpf-lider` (`HB`, `ACK`, `INVENTARIO`, `DATA`, `MANIFESTO`, `POSSE`).
3. **Selagem e escrita (`LeaderBot`)**: threads JDA (comandos Discord), thread da `/rajada` e temporizador `SELAGEM_MS` do `scheduler`.
4. **Recuperação (`Recovery`)**: chamadas `/recuperar` executadas assincronamente no `scheduler` e `recuperarTudo()` no arranque.

### Estruturas Partilhadas e Mecanismos de Sincronização

| Estrutura partilhada | Threads que acedem | Mecanismo de sincronização |
| --- | --- | --- |
| **`Catalog`** (`entradas`, `versaoManifesto`, `alteradoDesdeUltimoManifesto`, `catalogo.txt`, `manifesto.ver`) | Selagem, `PubSubHub` (`ACK`, `INVENTARIO`), `Reconciler`, `Recovery`, `/estado` | **`ReentrantReadWriteLock(true)`** (justo) + **snapshots defensivos (`EntradaCatalogo.copiar()`)**. Escritas (`adicionar`, `confirmar`, `adicionarReplica`, `removerReplica`, `aplicarManifestoRecuperado`, `prepararNovoManifesto`) adquirem o `writeLock` e reescrevem o disco atomicamente. Leituras (`listar`, `obter`, `chunksEntre`, `copias`) adquirem o `readLock` e devolvem cópias isoladas. |
| **`ReplicaRegistry`** (`monitores`, `inventarios`, `removidas`) e **`HeartbeatMonitor`** | `PubSubHub` (`HB`, `ACK`, `INVENTARIO`), `Reconciler`, selagem (`reserveAndChoose`, `libertar`), temporizador de `atualizarEstados`, `Recovery` | Todos os métodos públicos de `ReplicaRegistry` são **`synchronized`** no monitor da instância. `reserveAndChoose()` filtra candidatas, chama `Placement.choose()` e incrementa `reservados` numa única secção crítica atómica. |
| **`DesafioStore`** (`porChunk`, `desafios.txt`) | Selagem (`gerarParaChunk`), `Reconciler` (`consumir`), `Recovery` (`recuperarTudo`) | Métodos `synchronized` no monitor de `DesafioStore` com escrita atómica de `desafios.txt`. |
| **`ProcessoReplicacao`** (`replicacoes` map + conjuntos `tentadas`/`pendentes`/`confirmadas`/`enviadosStore`) | Selagem, `Reconciler` (reparações), `PubSubHub` (`tratarAck`), timeouts `ACK_TIMEOUT_MS` | `ConcurrentHashMap<String, ProcessoReplicacao>` + `synchronized (proc)` apenas nas transições de estado em memória (envio `hub.publish` ocorre **fora** do lock). |
| **Pedidos de rede correlacionados (`pendentesData`, `pendentesPosse`, `coletorManifestos`, `coletorInventarios`)** | `Reconciler`, `Recovery`, `PubSubHub` | `ConcurrentHashMap<String, CompletableFuture<...>>` indexado por `<pedido>`. **Nenhum lock de `Catalog` ou `ReplicaRegistry` é mantido durante esperas bloqueantes (`future.get(ACK_TIMEOUT_MS)`), prevenindo deadlocks e bloqueios no hub.** |
| **`LeaderBot` (`ultimoLsn`, `chunkAberto`, `registos.log`)** | JDA (`/registar`, `#arquivo`), `/rajada`, temporizador `SELAGEM_MS` | `synchronized` em `registar`, `selarEGravarChunk`, `forcarSelagem` e `definirUltimoLsn`. |

### Como se evita que o `Reconciler` leia o catálogo a meio da atualização de um `ACK`

Quando chega um `ACK` numa thread do `PubSubHub`, `tratarAck()` chama `catalog.confirmar(chunkId, replicaId)`:
1. `confirmar()` adquire o **`writeLock`** do `Catalog`.
2. Dentro do `writeLock`, adiciona a réplica ao `Set<String>` da entrada, promove `SELADO -> DURAVEL` se `numCopias >= max(W_MIN, maioria(R))`, marca `alteradoDesdeUltimoManifesto = true` e grava `catalogo.txt` atomicamente.
3. Só depois liberta o `writeLock`.

Se o `Reconciler` chamar `catalog.listar()` ou `catalog.copiasNaoMortas()` nesse exato instante, fica bloqueado na aquisição do **`readLock`** até o `writeLock` do `ACK` ser libertado. Além disso, como `catalog.listar()` devolve **cópias defensivas imutáveis** (`EntradaCatalogo.copiar()`), o reconciliador nunca observa um conjunto `replicas` parcialmente modificado nem um estado `SELADO`/`DURAVEL` inconsistente, e liberta imediatamente o `readLock` antes de executar qualquer operação de rede (`STORE`, `FETCH`, `DELETE`, `POSSE?`).

---

## 5. Secção 12 — Resultados das Falhas Injetadas (1–6)

Todos os ensaios abaixo foram executados com processos JVM independentes (líder + réplicas) e verificados com `ArquivoCheck` (resultados guardados em `experiencias/resultados/falha-1` a `falha-6`):

| Falha introduzida | Lado onde surgiu | Detetada por `ArquivoCheck`? | O que permitiu concluir |
| --- | --- | --- | --- |
| **Falha 1:** Reserva de espaço desativada (`-Dtpf.falha.semReserva=true`), com `/rajada 200 10` | **Líder** (`ReplicaRegistry.reserveAndChoose` não contabiliza `reservados` nem `usados` em voo) e **Réplicas** (**148 eventos `QUOTA`**: A=40, B=27, C=42, D=39) | **Sim** — Secção 2 detetou **54 chunks `< R`** (50 com 0 cópias, 1 com 1 cópia e 3 com 2 cópias) e Secção 3 mostrou as 4 réplicas saturadas a `96.06%` (consumindo toda a `MARGEM_BYTES`) | Sem reservas em voo, rajadas entre dois heartbeats enviam múltiplos chunks às mesmas réplicas com base num espaço livre obsoleto, causando colisão de quotas (`148` recusas `QUOTA`) e subreplicação massiva. |
| **Falha 2:** `chunkId` calculado sobre o texto em claro (`-Dtpf.falha.idClaro=true`) | **Réplicas** (recusam `STORE` porque `SHA-256(ciphertext) != chunkId`) e **Líder** (chunk fica sem confirmações) | **Sim** — Secção 2 detetou **`reais=[] (0) \| < R = 1`** (nenhuma réplica aceitou o chunk) | Calcular `chunkId` sobre o texto em claro quebra simultaneamente o endereçamento por conteúdo cifrado (impedindo a réplica *zero-knowledge* de verificar integridade) e vaza igualdade entre chunks idênticos. |
| **Falha 3:** Réplica envia `ACK` antes de gravar e termina imediatamente (`-Dtpf.falha.ackAntesGravar=true`) | **Réplicas** (A e B confirmam `ACK` e falham antes de gravar) e **Líder** (marca o chunk `DURAVEL` no catálogo) | **Sim** — Secção 2 detetou **`reais=[] (0) \| catalogo=[B, A] (2) [DIVERGENCIA]`** (`< R = 1`, `divergencias = 1`) | Um `ACK` só pode ser emitido **após** escrita atómica em disco; caso contrário o líder declara `DURAVEL` um chunk que não existe em nenhuma réplica (perda silenciosa de dados). |
| **Falha 4:** Reconciliador conta só réplicas `VIVA` (`-Dtpf.falha.soViva=true`), com réplica A suspensa 10 s (`NtSuspendProcess` / `NtResumeProcess`) | **Líder** (`Reconciler` vê A em `SUSPEITA` aos 6 s e dispara `SUBREPLICADO` + `REPARACAO` para C sem A nunca chegar a `MORTA`) | **Sim** — Secção 2 detetou **`> R = 1`** (`reais=[A, B, C, D] (4)` vs `catalogo=[D, B, C] (3) [DIVERGENCIA]`) e Secção 6 registou **`POSSE_FALHOU` em A** | Contar apenas réplicas `VIVA` provoca reparações e tráfego inúteis perante pausas/reinícios curtos (10 s < `MORTA_MS = 30 s`), criando cópias em excesso que depois têm de ser apagadas. |
| **Falha 5:** `recuperarTudo()` aceita o primeiro manifesto recebido (`-Dtpf.falha.primeiroManifesto=true`), repetindo 11(e) com manifesto antigo v1 em A | **Líder** (L2 aceitou o manifesto antigo v1 enviado primeiro por A e ignorou v2 de B, C e D) | **Sim** — Secção 1 detetou **`Duráveis perdidos: 20 [21..40]`** (só recuperou LSN `1..20` de 40 registos duráveis) | Uma réplica desatualizada ou maliciosa pode provocar *rollback* do catálogo devolvendo um manifesto antigo; esperar `ESPERA_MANIFESTO_MS` e escolher a versão mais alta autenticada é indispensável. |
| **Falha 6:** `nonce` fixo a 12 bytes a zero em todos os chunks (`-Dtpf.falha.nonceZero=true`) | **Líder** (`ChunkCrypto.cifrar` grava `AAAAAAAAAAAAAAAA` em todos os `.hdr`) | **Não** — `ArquivoCheck` reportou `0` duráveis perdidos, `0` divergências, `0` texto claro e `0` erros de integridade | `ArquivoCheck` valida propriedades externas observáveis, mas não audita a entropia dos nonces. Com `salt` aleatório por chunk (DEK distinta por chunk), a falha fica latente; se a mesma chave fosse reutilizada com nonce fixo em AES-GCM, quebraria confidencialidade (XOR dos ciphertexts) e autenticidade (recuperação da subchave GHASH `H`). |

---

## 6. Secção 13 — Tabelas de Métricas e Cenários de Falha (Valores Medidos)

### 6.1. Métricas de Desempenho (Ensaios 11(a)–11(d))

| Métrica | Valor medido |
| --- | --- |
| Tempo de um registo até `DURAVEL` (médio / máximo, s) | **`0.63 s` / `5.11 s`** *(média das execuções: 11(a) `0.222 s / 0.424 s`, 11(c) `1.036 s / 5.108 s`)* |
| Volume guardado até ao primeiro `SUBREPLICADO`: α = 0 / 1 / 2 (MB) | **`4.315` / `5.096` / `5.534` MB** *(138 / 163 / 177 chunks completos de 32 KB com R = 3; quotas 8, 2, 4, 6 MB)* |
| Desvio-padrão da ocupação relativa no fim de 11(b): α = 0 / 1 / 2 (pontos percentuais) | **`22.40` / `15.00` / `10.91` pp** *(α=0: A 46.1%, B 95.4%, C 97.7%, D 59.4%; α=1: A 60.2%, B 95.4%, C 97.7%, D 79.7%; α=2: A 70.0%, B 95.4%, C 97.7%, D 89.6%)* |
| Início da reparação após a falha de uma réplica (mínimo / médio / máximo, s) | **`30.90` / `31.33` / `32.01` s** *(11(c): A `+30.90 s`, C `+31.09 s`, D `+32.01 s`; 11(a): A `+31.47 s`)* |
| Duração da reparação, de `MORTA` ao último `ACK` (s) | **`2.17 s` (média)** *(11(c): A `1.79 s` / 9 chunks, C `1.14 s` / 13 chunks, D `3.59 s` / 18 chunks; 11(a): A `2.25 s` / 3 chunks)* |
| Convergência após `/config r` (2 / 4 / 3, s) | **`3.54` / `5.15` / `5.11` s** *(ensaio 11(d))* |
| Parte dos chunks novos recebida pela réplica E em 11(d) (%) | **`91.3%`** *(21 de 23 chunks novos; quota de E = 10 MB)* |
| Chunks com número de cópias diferente de R no fim de cada ensaio | **`0`** em 11(a), 11(c), 11(d), 11(e), 11(e)-var e 11(f) *(em 11(b) termina propositadamente no 1.º `SUBREPLICADO`: 2, 2 e 3 chunks)* |
| Ocorrências de texto em claro nas pastas das réplicas | **`0`** em todos os ensaios (verificado por `ArquivoCheck`) |

### 6.2. Cenários de Falha (Ensaios 11(c), 11(e) e 11(f))

| Cenário (ensaio) | Escritas aceites durante a falha? | Menor número de cópias de um chunk | Registos perdidos | Quem detetou e quando | Reposição sem intervenção? |
| --- | --- | --- | --- | --- | --- |
| **Falha de uma réplica (11c)** | **Sim** (o líder continua operacional com as 3 réplicas restantes) | **2** (`R - 1` durante a janela `MORTA_MS + RECONCILIACAO_MS`) | **0** (`400/400` preservados) | `ReplicaRegistry` / `HeartbeatMonitor`: `SUSPEITA` em ~6 s, `MORTA` em `28.65–30.16 s`; 1.ª `REPARACAO` em `30.90–32.01 s` | **Sim** (reparação automática até `R = 3` e `DELETE` do excesso no regresso) |
| **Perda do disco do líder (11e)** | **Não** (líder em baixo até arrancar novo líder) | **3** (chunks duráveis intactos nas réplicas) | **14** (`LSN 146..159`, **todos nunca selados**; **`0` duráveis perdidos**) | Novo líder no arranque ao detetar ausência de `catalogo.txt` com `master.key` presente (`recuperarTudo()` em ~10 s) | **Sim** (arranque automático reconstrói `catalogo.txt` e `registos.log` e retoma em `LSN + 1`) |
| **Manifesto antigo numa réplica (11e variante)** | **Não** (durante a indisponibilidade do líder) | **3** | **15** (`LSN 146..160`, **selados sem `DURAVEL`**; **`0` duráveis perdidos**; manifesto antigo v1 ignorado) | `Recovery.recuperarTudo()` após esperar `ESPERA_MANIFESTO_MS = 10 s`, comparando versões autenticadas e escolhendo a mais alta | **Sim** (manifesto antigo ignorado; versão seguinte publicada > recuperada atualiza a réplica desatualizada) |
| **Byte alterado em B (11f)** | **Sim** | **2** (2 cópias íntegras + 1 corrompida) | **0** (`80/80` recuperados) | `Recovery.pedirChunk()` via verificação `SHA-256` antes de decifrar (`INTEGRIDADE;<chunk>;B`) na leitura/recuperação (ou `Reconciler.desafiarPosse()` via `POSSE_FALHOU`) | **Sim** (cópia removida do catálogo e reposta por `REPARACAO` via `FETCH` a réplica íntegra) |
| **Chunks trocados em C (11f)** | **Sim** | **2** (2 cópias íntegras + 1 trocada) | **0** (`80/80` recuperados) | `Recovery.pedirChunk()` (`INTEGRIDADE`) ao ler ou `Reconciler.desafiarPosse()` (`POSSE_FALHOU;hash-invalido`) nas rondas periódicas | **Sim** (cópia removida do catálogo e sobrescrita com `STORE` de reparação) |
| **Chunks apagados em D sem falha do processo (11f)** | **Sim** | **2** | **0** (`80/80` recuperados) | `Reconciler.desafiarPosse()` (`POSSE_FALHOU;timeout` em 2 chunks) e `Reconciler.onInventario()` (`INVENTARIO_FALTA` no 3.º chunk) | **Sim** (`REPARACAO` automática repõe todas as 3 cópias em D) |

---

## 7. Questões de Reflexão

### 1. Porque é que é o **catálogo**, e não as réplicas, que torna os dados recuperáveis? O que se perderia se só existissem os chunks?
Na replicação parcial heterogénea, nenhuma réplica possui o conjunto completo de chunks nem conhece a que intervalo de LSN pertence cada ficheiro `<chunkId>.bin` (que é apenas texto cifrado opaco endereçado pelo hash). É o **catálogo** que guarda o mapeamento global `(chunkId -> [lsnDe..lsnAte], tamanho, conjunto de réplicas, estado)`.
Se só existissem os chunks nas réplicas (sem catálogo nem manifesto):
- o líder teria de recolher o inventário de todas as réplicas e **descarregar e decifrar todos os chunks de toda a rede** para descobrir que LSNs existiam;
- **nunca saberia se faltava algum chunk inteiro** (uma réplica offline ou apagada deixaria uma lacuna silenciosa sem que o líder pudesse distinguir entre "chunk nunca existiu" e "chunk perdido"), nem saberia quantas cópias faltavam ou que réplicas tinham deixado de ter cópias confirmadas.

### 2. Na Figura 4, o que acontece a `c1` quando A regressa em *t* = 62 s com o manifesto v1? Porque é que v1 é ignorado, e o que garante que uma réplica não consegue fazer passar um manifesto falso?
- **O que acontece a `c1`:** como o `chunkId` é o `SHA-256` do texto cifrado (*content-addressable*), a cópia antiga de `c1` trazida por A tem exatamente o mesmo conteúdo bit a bit que `c1` em B, C e D. Quando A envia `INVENTARIO`, `onInventario()` volta a contabilizar A no catálogo, fazendo `c1` passar a **4 cópias** (`{A, B, C, D} > R = 3`). Na ronda seguinte do reconciliador, `removerExcesso()` envia `DELETE;c1` à réplica com **menos espaço livre** — neste caso **B** (quota 2 MB) — mantendo `c1` em `{A, C, D}` e publicando o manifesto v3.
- **Porque é que v1 é ignorado:** `recuperarTudo()` aguarda toda a janela `ESPERA_MANIFESTO_MS` (10 s) e compara todas as respostas autenticadas; como B, C e D devolvem `v2 > v1`, o manifesto `v1` de A é descartado.
- **Porque é que nenhuma réplica consegue forjar um manifesto falso:** o manifesto é cifrado e autenticado com **AES-256-GCM** usando uma DEK derivada da **`master.key`** (que nunca sai do líder) e com `aad = "tpf-v1" || versaoChave || salt || nonce`, além de o número de versão estar duplicado **dentro** do texto cifrado autenticado (`TPF-MANIFESTO;1;<versao>`). Sem a `master.key`, qualquer tentativa de forjar ou alterar um manifesto (incluindo inflacionar o número de versão no cabeçalho) falha na verificação do hash ou na tag GCM (`AEADBadTagException`).

### 3. Que informação dá o manifesto v3 a uma réplica que o guarda? Justificar com o modelo *zero-knowledge*.
O manifesto é cifrado com `ChunkCrypto` e alinhado com padding de `PAD_BYTES` (4096 B) antes de sair do líder. Assim, a réplica que guarda `manifesto.bin` vê apenas metadados externos mínimos: o número de **versão** (`3`), o `chunkId` (hash do criptograma), `versaoChave`, `salt`, `nonce`, o **tamanho arredondado a múltiplos de 4 KB** e o instante em que recebeu o manifesto.
Pelo modelo *zero-knowledge*, a réplica **não consegue extrair** quaisquer `chunkId` de outros chunks, que outras réplicas existem ou que chunks guardam, quais os intervalos de LSN nem o conteúdo dos registos. Apenas observa o ritmo das atualizações de versão e o crescimento aproximado do catálogo em blocos de 4 KB.

### 4. Porque é que o `chunkId` é calculado sobre o texto cifrado e não sobre o texto em claro? Relacionar com a Falha 2.
Há duas razões fundamentais (ambas demonstradas na **Falha 2**):
1. **Verificabilidade *zero-knowledge* nas réplicas:** a réplica nunca tem o texto em claro. Ao definir `chunkId = SHA-256(ciphertext)`, qualquer réplica consegue verificar autonomamente no `STORE` que recebeu e gravou os bytes intactos sem precisar da `master.key`. Na Falha 2 (`-Dtpf.falha.idClaro=true`), todas as réplicas calcularam `SHA-256(ciphertext) != chunkId` e recusaram o `STORE`, deixando o chunk com **0 cópias**.
2. **Confidencialidade (*zero-knowledge*):** se `chunkId = SHA-256(plaintext)`, dois chunks com o mesmo texto em claro (ou um atacante que tente adivinhar um texto curto e calcule o seu SHA-256) produziriam o **mesmo `chunkId`**, permitindo ataques de confirmação de conteúdo (*plaintext confirmation*) e deteção de mensagens repetidas. Sobre o texto cifrado com `salt` e `nonce` aleatórios, dois chunks idênticos produzem criptogramas e `chunkId` completamente indistinguíveis.

### 5. Mostrar no código onde se constrói o `aad`, onde se verifica o hash antes de decifrar e como `recuperarTudo` escolhe a versão mais alta.

1. **Construção do `aad`** — [`ChunkCrypto.java` (linhas 157–164)](file:///C:/Users/Hp/Desktop/SD-P3/Sprints/E2-04/tpf-lider/src/main/java/tpf/ChunkCrypto.java#L157-L164):
   ```java
   public static byte[] construirAad(int keyVersion, byte[] salt, byte[] nonce) throws IOException {
       ByteArrayOutputStream baos = new ByteArrayOutputStream();
       baos.write("tpf-v1".getBytes(StandardCharsets.UTF_8));
       baos.write(ByteBuffer.allocate(4).putInt(keyVersion).array());
       baos.write(salt);
       baos.write(nonce);
       return baos.toByteArray();
   }
   ```
2. **Verificação do hash `SHA-256` ANTES de decifrar** — em [`ChunkCrypto.java` (linhas 128–131)](file:///C:/Users/Hp/Desktop/SD-P3/Sprints/E2-04/tpf-lider/src/main/java/tpf/ChunkCrypto.java#L128-L131) (aplicado a chunks e manifestos), reforçado explicitamente em [`Recovery.java` (linhas 196–208)](file:///C:/Users/Hp/Desktop/SD-P3/Sprints/E2-04/tpf-lider/src/main/java/tpf/Recovery.java#L196-L208) para chunks e em [`Recovery.java` (linhas 470–476)](file:///C:/Users/Hp/Desktop/SD-P3/Sprints/E2-04/tpf-lider/src/main/java/tpf/Recovery.java#L470-L476) para manifestos:
   ```java
   // ChunkCrypto.open(...) — linhas 128-131
   if (!verificarHash(chunkId, ciphertext)) {
       throw new SecurityException("INTEGRIDADE: SHA-256 do texto cifrado não coincide com " + chunkId);
   }
   // Só depois valida keyVersion, deriva DEK e chama cipher.doFinal(ciphertext)
   ```
   ```java
   // Recovery.pedirChunk(...) — linhas 196-208
   if (!ChunkCrypto.verificarHash(chunkId, dados)) {
       logger.accept("INTEGRIDADE;" + chunkId + ";" + replica);
       ...
       continue;
   }
   plaintext = ChunkCrypto.open(chunkId, data.versaoChave(), salt, nonce, dados, masterKey);
   ```
3. **Escolha da versão mais alta em `recuperarTudo()`** — [`Recovery.java` (linhas 365–381)](file:///C:/Users/Hp/Desktop/SD-P3/Sprints/E2-04/tpf-lider/src/main/java/tpf/Recovery.java#L365-L381):
   ```java
   List<ManifestoRecebido> snapshot;
   synchronized (recebidos) {
       snapshot = new ArrayList<>(recebidos);
   }
   for (ManifestoRecebido rec : snapshot) {
       Catalog.ManifestoConteudo c = autenticaManifesto(rec);
       if (c == null) {
           logger.accept("INTEGRIDADE;manifesto;" + rec.replica());
           falhasIntegridade.add("manifesto@" + rec.replica());
           continue;
       }
       if (c.versao() > melhorVersao) {
           melhorVersao = c.versao();
           melhorConteudo = c;
       }
   }
   ```

### 6. Que inconsistência pode ocorrer se o reconciliador ler o catálogo durante o processamento de um `ACK`? Como foi evitada?
Sem sincronização adequada, o reconciliador poderia:
- sofrer `ConcurrentModificationException` ao iterar `entradas` ou o conjunto `replicas` de uma `EntradaCatalogo` enquanto a thread do hub adiciona a réplica do `ACK`;
- observar um estado intermédio (por exemplo, ver apenas `R - 1` cópias enquanto o `R`-ésimo `ACK` está a ser processado e ainda antes de gravar `catalogo.txt`), disparando uma reparação espúria (`STORE` desnecessário, consumo temporário de quota e remoção posterior por excesso);
- ou ler uma entrada com `replicas.size() >= W_MIN` ainda marcada como `SELADO` antes de a promoção a `DURAVEL` completar.

Na nossa implementação, este risco foi eliminado com um **`ReentrantReadWriteLock(true)`** em `Catalog` combinado com **snapshots defensivos** (`EntradaCatalogo.copiar()`): o `ACK` executa toda a atualização + promoção a `DURAVEL` + escrita atómica de `catalogo.txt` sob `writeLock`, e o `Reconciler` lê apenas snapshots consistentes sob `readLock`, libertando-o antes de qualquer envio de rede.

### 7. Porque é que as cópias de réplicas `SUSPEITA` continuam a contar? Comparar com os resultados da Falha 4.
A fase `SUSPEITA` (`6 s` a `30 s` sem heartbeat) existe para absorver reinícios breves, pausas de sistema operativo (como suspensão temporária ou congestão de rede) sem desencadear imediatamente a cópia de todos os chunks da réplica. Troca-se uma exposição temporária de ~30 s pela estabilidade da rede e do disco.
Na **Falha 4** (`-Dtpf.falha.soViva=true`), suspendemos a réplica A durante **10 s** (`NtSuspendProcess` / `NtResumeProcess`). Embora A nunca tenha chegado a `MORTA` (`10 s < 30 s`), logo aos 6 s (quando passou a `SUSPEITA`) o reconciliador marcou os chunks como `SUBREPLICADO`, disparou `REPARACAO` desnecessária para C e, ao retomar A, o sistema ficou com 4 cópias físicas (`> R`, divergência detetada pelo `ArquivoCheck`), desperdiçando largura de banda, disco e trabalho de remoção posterior.

### 8. No ensaio 11(e), quantos registos se perderam? Coincidem com os do chunk aberto ou à espera de `ACK`? Relacionar com a janela de durabilidade.
Nos nossos ensaios reais de **11(e)**:
- **11(e) normal:** perderam-se **14 registos** (`LSN 146..159` de 159), classificados pelo `ArquivoCheck` como **14 nunca selados** (estavam no chunk aberto no momento do crash), **0 selados sem `DURAVEL`** e **0 duráveis perdidos**.
- **11(e) variante (manifesto antigo):** perderam-se **15 registos** (`LSN 146..160` de 160), classificados como **0 nunca selados**, **15 selados sem `DURAVEL`** (o chunk tinha acabado de selar e não estava ainda confirmado/persistido no manifesto antes da queda) e **0 duráveis perdidos**.

Em ambos os casos, 100% dos registos perdidos correspondem exatamente a registos ainda dentro da **janela de durabilidade** (`SELAGEM_MS + ACK_TIMEOUT_MS = 5 s + 4 s = 9 s`, tempo máximo entre o registo local em `registos.log` e a receção de `W` `ACK` válidos + manifesto). Nenhum registo que já estivesse durável e refletido no manifesto se perdeu.

### 9. Porque é que os desafios de posse são pré-calculados pelo líder e não podem ser reutilizados?
- **Porque são pré-calculados na selagem:** o líder pode apagar os ficheiros locais em `selados/` (para poupar disco) ou não querer manter cópias completas de todos os chunks em memória/disco para sempre. Pré-calculando `DESAFIOS_POR_CHUNK = 8` pares `(inicio, comprimento, nonce, SHA-256(nonce || bytes))` na selagem (apenas ~100 bytes por desafio em `desafios.txt`), o líder consegue provar posteriormente que a réplica ainda possui os bytes exatos sem precisar de guardar o chunk original.
- **Porque não podem ser reutilizados:** se o mesmo desafio `(inicio, comprimento, nonce)` fosse enviado uma segunda vez, uma réplica maliciosa poderia guardar apenas a resposta `SHA-256(nonce || bytes)` (32 bytes) ou apenas aquela fatia de 1 KB e apagar todo o resto do chunk, continuando a passar sempre nas verificações repetidas (*replay attack*). Remover definitivamente cada desafio de `desafios.txt` ao usá-lo impede esta batota.

### 10. A recuperação depende de um único líder. Que problema novo surge ao substituí-lo por um conjunto de candidatos que partilhem a master key?
Substituir o líder único por um conjunto de candidatos (por exemplo, usando eleição de líder tipo RAFT das fichas anteriores) introduz **dois novos problemas críticos**:
1. **Segurança e gestão da `master.key`:** partilhar a mesma chave mestra por vários nós multiplica a superfície de ataque (o comprometimento de **qualquer** candidato expõe todos os dados do arquivo), exige um canal seguro de distribuição/rotação de chaves e impede revogar facilmente um candidato comprometido sem re-cifrar ou rodar a chave.
2. **Consistência de escrita (*split-brain* / *fencing*):** numa partição de rede, dois candidatos que ambos possuem a `master.key` podem julgar-se líderes simultaneamente e emitir **LSNs duplicados** e **manifestos com a mesma versão** (ou versões divergentes) com conteúdos diferentes, corrompendo a ordem total do log e o catálogo. Seria necessário um mecanismo de consenso/termo (*fencing token* ou `term` do RAFT verificado pelas réplicas) para que as réplicas rejeitassem `STORE`, `DELETE` e `MANIFESTO` de um líder deposto.
