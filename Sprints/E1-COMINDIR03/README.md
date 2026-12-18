# COMINDIR03 · Relógios Lógicos e Relógios Vetoriais sobre Partições

Implementação da ficha **COMINDIR03** em **Java 11+** (sem bibliotecas externas), dando continuidade à **COMINDIR02** com relógios lógicos de **Lamport** (*L*) e **relógios vetoriais** (*V*) mantidos pelos líderes de partição, um **processador de alarmes** (`AlarmProcessor`) que cria dependências causais entre partições e o verificador *a posteriori* (`CausalCheck`).

---

## 1. Arquitetura e Projetos

Todos os projetos usam o pacote **`rep03`** e o prefixo de tópicos **`rep03`** (`rep03-in-p<k>` e `rep03-p<k>`):

| Projeto | Classes principais | Papel |
| --- | --- | --- |
| **`rep03-produtor`** | `Producer`, `VectorClock`, `SensorRecord`, `Wire`, `Partitioner`, `IpfsPubSub` | Injeta leituras de sensores com `L = 0` e `V = (0,...,0)` (não observa registos). |
| **`rep03-lider`** | `PartitionLeader`, `RecordFile`, `VectorClock`, `SensorRecord`, `Wire`, `Partitioner`, `IpfsPubSub` | Dono da partição *k*: numa única secção `synchronized (lock)` atualiza `L`, faz `merge` + `tick(k)` em `V`, atribui `seq`, valida `V[k] == seq`, grava `lider-p<k>.txt` e publica `REG`. No arranque retoma `seq`, `L` e `V` via `RecordFile.last()`. |
| **`rep03-processador`** | `AlarmProcessor`, `VectorClock`, `SensorRecord`, `Wire`, `Partitioner`, `IpfsPubSub` | Subscreve `rep03-p0..p<N-1>` (uma *thread* por partição), acumula `Lp`/`Vp` de todos os registos (ignora `ALARM-*` e duplicados `k#seq`) e, para temperatura ≥ `Wire.LIMIAR_ALARME` (`28.0 °C`), publica `IN;ALARM-<sensor>;<temp>;<Lp>;<Vp>` usando `vp.copy()`. |
| **`rep03-replica`** | `PartitionReplica`, `CausalCheck`, `RecordFile`, `VectorClock`, `SensorRecord`, `Wire`, `Partitioner`, `IpfsPubSub` | `PartitionReplica` aplica registos pela regra da COMINDIR02 (sem entrega causal e sem atualizar relógios) e regista instantes de escrita em `escritas-replica-<id>.txt`. `CausalCheck` analisa `lider-p*.txt` e escreve `vista-lamport.txt` e `relatorio-causal.txt`. |
| **`testes`** | `TestSuiteRep03` | Suite automatizada com emulador HTTP local do PubSub do IPFS que valida os testes unitários, os ensaios **7(a)–7(e)** e as **5 falhas deliberadas (8)**. |

---

## 2. Como Compilar e Executar

### 2.1. Compilar os 4 projetos

```powershell
cd Sprints\E1-COMINDIR03
powershell -ExecutionPolicy Bypass -File .\compilar.ps1
```

### 2.2. Executar todos os testes automatizados (sem precisar de daemon IPFS)

```powershell
cd Sprints\E1-COMINDIR03
powershell -ExecutionPolicy Bypass -File .\testar.ps1
```

### 2.3. Execução manual com IPFS (`N = 3`, atribuição de réplicas da COMINDIR02)

Arrancar primeiro o daemon IPFS (`ipfs daemon --enable-pubsub-experiment`) e respeitar sempre a ordem **réplicas → líderes → processador → produtor** (em terminais separados na mesma pasta de trabalho):

```powershell
# 1. Réplicas (R1: p0,p1 | R2: p1,p2 | R3: p2,p0)
java -cp rep03-replica\out rep03.PartitionReplica 1 0,1 5001
java -cp rep03-replica\out rep03.PartitionReplica 2 1,2 5001
java -cp rep03-replica\out rep03.PartitionReplica 3 2,0 5001

# 2. Líderes (p0, p1, p2)
java -cp rep03-lider\out rep03.PartitionLeader 0 3 127.0.0.1 http://127.0.0.1:5001/api/v0
java -cp rep03-lider\out rep03.PartitionLeader 1 3 127.0.0.1 http://127.0.0.1:5001/api/v0
java -cp rep03-lider\out rep03.PartitionLeader 2 3 127.0.0.1 http://127.0.0.1:5001/api/v0

# 3. Processador de alarmes
java -cp rep03-processador\out rep03.AlarmProcessor 3 http://127.0.0.1:5001/api/v0

# 4. Produtor
java -cp rep03-produtor\out rep03.Producer 3 http://127.0.0.1:5001/api/v0
```

No final de cada ensaio, correr o `CausalCheck`:

```powershell
java -cp rep03-replica\out rep03.CausalCheck 3 .
# Para o ensaio 7(e), passar também escritas-replica-1.txt:
java -cp rep03-replica\out rep03.CausalCheck 3 . escritas-replica-1.txt
```

---

## 3. Ensaio 8 — Falhas Deliberadas

Todas as falhas podem ser reproduzidas via propriedades `-Dfalha.*` (desligadas por omissão):

| Falha introduzida | Flag JVM | Lado onde surgiu | Detetada por `CausalCheck`? | O que permitiu concluir |
| --- | --- | --- | --- | --- |
| Líder que incrementa *V*[*k*] sem fazer `merge` com *V*<sub>msg</sub> | `-Dfalha.semMerge=true` | **Líder** (`PartitionLeader`) | **Não** nas verificações base (`V[k]=seq` e condição de relógio mantêm-se; detetável pela verificação adicional `alarmesSemOrigem = 1` e por `causais = 0`) | Sem `merge`, as componentes de outras partições ficam sempre a zero; o vetor degenera num contador local e **apaga** as dependências causais entre partições. |
| Líder que atualiza *L* sem considerar *L*<sub>msg</sub> | `-Dfalha.semLamportMsg=true` | **Líder** (`PartitionLeader`) | **Sim** (`violacoesRelogio >= 1`: *a* → *c* mas *L*(*a*) ≥ *L*(*c*)) | Sem `max(L, L_msg) + 1`, o relógio de Lamport viola a **condição de relógio** quando um evento numa partição depende de outro noutra partição com *L* igual ou superior. |
| Líder reiniciado com *L* e *V* a zero | `-Dfalha.reinicioZero=true` | **Líder** no arranque (`arranque()`) | **Sim** (`violacoesVkSeq >= 1`: `V[k] != seq`) | Se o líder não retomar `L` e `V` a partir de `RecordFile.last()`, o vetor recua após reinício, quebrando o invariante *V*[*k*] = `seq` e podendo tornar eventos posteriores incomparáveis ou anteriores a eventos passados. |
| Processador que publica o vetor sem `copy()`, alterado depois por outra *thread* | `-Dfalha.semCopy=true` | **Processador** (`AlarmProcessor`, corrida entre *threads*) | **Sim** (`violacoesRelogio >= 1` quando o vetor é mutado por outra *thread* após a captura de `Lp`, gerando `V` inconsistente com `L`) | Como `VectorClock` é mutável e não sincronizado, publicar a referência partilhada permite que outra *thread* altere o vetor antes da serialização, fabricando **falsas dependências causais** e violando a coerência entre *L* e *V*. |
| Produtor executado com N = 4 e restantes processos com N = 3 | `Producer 4` vs líderes `N = 3` | **Líder** na receção de `IN` (`VectorClock.parse(f[3], 3)`) | **N/A** (nenhum registo é aceite: `0` linhas escritas em `lider-p*.txt`) | O tamanho do vetor é fixo (`N`); uma discrepância de `N` faz rejeitar todas as mensagens `IN` (além de o `Partitioner(4)` encaminhar sensores para partições diferentes das esperadas pelos líderes `N = 3`). |

---

## 4. Secção 9 — Valores Medidos no Ensaio 7(c) (Média de 3 Execuções)

Resultados obtidos em `rajada 300 10` com `AlarmProcessor` ativo (`N = 3`):

| Métrica | Exec. 1 | Exec. 2 | Exec. 3 | **Média** |
| --- | --- | --- | --- | --- |
| Registos por partição (`p0` / `p1` / `p2`) | 131 / 103 / 108 | 122 / 99 / 123 | 120 / 111 / 106 | **124.3 / 104.3 / 112.3** |
| Alarmes publicados | 42 | 44 | 37 | **41.0** |
| Pares entre partições causalmente relacionados | 19 344 | 14 725 | 9 388 | **14 485.7** |
| Pares entre partições concorrentes | 19 421 | 24 536 | 28 418 | **24 125.0** |
| Pares concorrentes com *L* distinto (proporção) | 19 112 (98.4%) | 24 216 (98.7%) | 28 095 (98.9%) | **23 807.7 (98.7%)** |
| Tamanho médio de uma mensagem `REG` sem carimbos (bytes) | 50.8 | 50.8 | 50.7 | **50.8** |
| Tamanho médio de uma mensagem `REG` com carimbos (bytes) | 62.3 | 62.2 | 61.7 | **62.1** (+11.3 B) |

*(No ensaio 7(b), com o processador parado, obtiveram-se **0** pares causalmente relacionados entre partições e **29 591** pares concorrentes, dos quais **99.1%** tinham *L* distinto.)*

---

## 5. Secção 10 — Reflexão Crítica

1. **Lamport e concorrência:**
   Em média, **98.7%** dos pares concorrentes no ensaio 7(c) (e **99.1%** em 7(b), sem alarmes) têm valores de *L* distintos — e os restantes ~1.3% empatados são desempatados arbitrariamente pelo número de partição *k* em `vista-lamport.txt`. Ou seja, o relógio de Lamport impõe uma ordem a **100%** dos pares concorrentes (98.7% já por *L* estritamente menor). Usar `vista-lamport.txt` para concluir que uma leitura provocou um alarme levaria a **falsas relações causais**: basta que uma leitura independente numa partição tenha *L* menor do que um alarme noutra partição para aparecer antes dele em `vista-lamport.txt`, apesar de serem concorrentes (*b* ∥ *c*).

2. **Dimensão do vetor:**
   Com `N = 3`, os carimbos (`;L;V0,V1,V2`) acrescentam em média **+11.3 bytes** por mensagem `REG` (~22% de sobrecarga sobre os 50.8 bytes originais), dos quais ~8 bytes correspondem ao vetor `V0,V1,V2`. O custo cresce linearmente com o número de partições: **$O(N)$** componentes por mensagem (e por linha de ficheiro). Se `N` puder variar dinamicamente em funcionamento (por exemplo, passar de 3 para 4 partições), os vetores já gravados nos ficheiros e as mensagens em trânsito deixam de ter dimensão compatível (`VectorClock.parse` falha, como observado na Falha 5), exigindo relógios vetoriais de dimensão variável (mapas `{processo -> contador}`), mecanismo fora do âmbito desta ficha.

3. **Relógios e números de sequência:**
   Embora se verifique *V*[*k*] = `seq` em todos os registos da partição *k*, os números de sequência **não** se tornam inúteis nem o mecanismo da COMINDIR02 desaparece:
   - O **vetor *V*** acrescenta a **causalidade entre partições** (permite decidir se *a* → *b*, *b* → *a* ou *a* ∥ *b* entre eventos de líderes distintos).
   - O **`seq`** (equivalente à componente local *V*[*k*]) continua a ser o mecanismo simples e local que deteta **lacunas** numa partição (`seq > ultimo + 1`), rejeita **duplicados** (`seq <= ultimo`) e delimita intervalos exatos de **recuperação por TCP** (`PEDIDO <de> <ate>`).

4. **Entrega causal:**
   No ensaio 7(e), a Réplica 1 (que guarda `p0` e `p1`) escreveu o alarme `ALARM-S01` em `p1` **antes** da leitura `S01` em `p0` que o originou. Para impedir isto, antes de aplicar um registo `r` da partição `p1` com vetor `V(r)`, a Réplica 1 teria de **reter** `r` até que, além de `r.seq == ultimo[1] + 1`, se verificasse `V(r)[0] <= ultimo[0]` (isto é, todas as dependências de `p0` conhecidas por `r` já tivessem sido aplicadas localmente). Esta condição só pode ser avaliada sobre as partições que a própria réplica guarda (`p0` e `p1`) porque a réplica **não subscreve nem conhece o estado de `p2`** (`ultimo[2]` não existe na Réplica 1). Este mecanismo de **entrega causal** está explicitamente **fora do âmbito** desta ficha (Secção 2.1).

5. **Troço produtor → líder:**
   **Não.** Como o produtor não é um processo gerador de eventos e envia sempre `L = 0` e `V = (0,...,0)`, se uma mensagem `IN` se perder entre o produtor e o líder, o líder nunca chega a atribuir-lhe `seq`, não incrementa `L` nem `V[k]`, e a mensagem seguinte chega igualmente com `L = 0` e `V = (0,...,0)`. Assim, uma leitura perdida nesse troço **não deixa qualquer vestígio** nos números de sequência nem nos relógios.
