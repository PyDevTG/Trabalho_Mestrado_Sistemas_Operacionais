Explicação detalhada do código miniscada.py
1. Imports
O código importa apenas bibliotecas padrão do Python, cada uma com uma função específica:
•
os: fornece funções para interação com o sistema operacional, como criação de arquivos, diretórios e FIFOs.
•
sys: manipula parâmetros e fluxos do sistema, usado para mensagens de erro (sys.stderr).
•
time: fornece funções de tempo, como sleep e time.time() para timestamps.
•
signal: manipula sinais do sistema, usado para capturar SIGINT (Ctrl+C) e encerrar processos de forma controlada.
•
random: gera números aleatórios, usado para simular leituras de sensores.
•
threading: permite criar threads, eventos e sincronização entre threads dentro de um processo.
•
multiprocessing: cria processos separados, gerencia memória compartilhada (Manager), semáforos (Semaphore), filas de mensagens (Queue) e eventos (Event).
2. Variáveis e objetos globais
Configurações
FIFO_PATH = "/tmp/miniscada_cmd_fifo"
NUM_MACHINES = 3
NUM_SENSORS = 3
•
FIFO_PATH: caminho do FIFO usado para comunicação com outro terminal.
•
NUM_MACHINES: número de máquinas simuladas.
•
NUM_SENSORS: número de sensores por máquina.
Memória compartilhada e estrutura global
manager = Manager()
gshm = manager.dict()
for i in range(NUM_MACHINES):
gshm[i] = manager.dict({
"id": i,
"alive": True,
"sensors": [0.0 for _ in range(NUM_SENSORS)],
"alarm": False,
"race_mode": False,
"last_update": time.time()
})
•
manager: objeto do multiprocessing.Manager que cria estruturas de dados compartilhadas entre processos.
•
gshm: dicionário global compartilhado, cada chave é o id da máquina e cada valor é outro dicionário contendo:
o
id: identificador da máquina.
o
alive: indica se o processo da máquina está rodando.
o
sensors: lista com leituras dos sensores.
o
alarm: flag de alarme.
o
race_mode: modo de corrida (desativa semáforos para testes de concorrência).
o
last_update: timestamp da última atualização.
Semáforos
semaphores = [Semaphore(1) for _ in range(NUM_MACHINES)]
•
Cada máquina possui seu próprio semáforo para proteger acesso à memória compartilhada (gshm) quando não está em race_mode.
•
Função: evitar condições de corrida ao ler/escrever dados da máquina.
Filas de mensagens e eventos
mq = Queue(maxsize=100)
supervisor_running = Event()
supervisor_running.set()
machine_procs = [None] * NUM_MACHINES
•
mq: fila de mensagens compartilhada entre processos para logs e alarmes.
•
supervisor_running: evento global usado para manter o loop principal do supervisor ativo ou encerrar.
•
machine_procs: lista para armazenar os processos das máquinas.
3. Funções
3.1 Função utilitária
def now_str():
t = time.localtime()
return f"{t.tm_hour:02d}:{t.tm_min:02d}:{t.tm_sec:02d}"
•
Retorna o horário atual no formato HH:MM:SS.
3.2 sensor_thread_fn
def sensor_thread_fn(machine_id: int, stop_event: threading.Event):
"""Sensor thread: generates readings and writes to shared memory."""
•
Thread que simula leituras de sensores.
•
Gera valores aleatórios entre 20.0 e 45.0.
•
Seleciona aleatoriamente qual sensor atualizar.
•
Bloqueia o semáforo da máquina se não estiver em race_mode para evitar condições de corrida.
•
Atualiza gshm[machine_id]["sensors"] e gshm[machine_id]["last_update"].
•
Se o valor ultrapassar 35.0, seta alarm = True e envia mensagem para a fila mq.
•
Faz pausas aleatórias para simular tempo de leitura.
3.3 monitor_thread_fn
def monitor_thread_fn(machine_id: int, stop_event: threading.Event):
"""Monitor thread: checks for alarm flag and notifies supervisor via mq."""
•
Thread que verifica periodicamente a flag alarm da máquina.
•
Bloqueia o semáforo para leitura se não estiver em race_mode.
•
Se encontrar alarme, envia mensagem para a fila mq e reseta a flag.
3.4 machine_process_main
def machine_process_main(machine_id: int):
"""Entry point for each machine process. Spawns sensor/monitor threads."""
•
Função principal de cada processo de máquina.
•
Cria:
o
NUM_SENSORS threads de sensores.
o
1 thread de monitoramento.
•
Cada thread acessa a memória compartilhada da máquina.
•
O processo permanece vivo até receber SIGTERM.
•
No encerramento, sinaliza stop_event e marca alive = False.
3.5 logger_thread_fn
def logger_thread_fn(stop_event: threading.Event):
"""Thread to print messages from the message queue."""
•
Thread do supervisor que lê mensagens da fila mq e imprime no terminal.
•
Continua rodando enquanto o supervisor estiver ativo ou a fila não estiver vazia.
3.6 fifo_thread_fn
def fifo_thread_fn(stop_event: threading.Event):
"""Thread that listens to the FIFO for commands."""
•
Thread que cria e lê o FIFO (/tmp/miniscada_cmd_fifo) para receber comandos de outro terminal.
•
Comandos possíveis:
o
status: imprime o estado atual das máquinas.
o
race <id>: alterna o race_mode da máquina.
o
stop <id>: encerra o processo da máquina.
o
shutdown: encerra todas as máquinas e o supervisor.
•
Bloqueia semáforos para leitura se não estiver em race_mode.
•
Remove o FIFO ao encerrar.
3.7 main
def main():
print("MiniSCADA supervisor starting...")
•
Função principal do supervisor.
•
Captura SIGINT (Ctrl+C) para desligamento seguro.
•
Cria processos de máquinas (Process) usando machine_process_main.
•
Cria threads do supervisor:
o
logger_thread_fn para logs.
o
fifo_thread_fn para comandos via FIFO.
•
Loop principal do supervisor:
o
Verifica alarms das máquinas e envia para fila mq.
o
Bloqueia semáforos ao ler se não estiver em race_mode.
•
Ao encerrar:
o
Define stop_event.
o
Termina todos os processos de máquinas.
o
Aguarda o término das threads.
o
Remove FIFO.
4. Conceitos de concorrência e IPC aplicados
1.
Processos e threads
o
Cada máquina é um processo independente (multiprocessing.Process).
o
Cada processo tem várias threads (threading.Thread) para sensores e monitoramento.
2.
Sincronização
o
Semáforos (Semaphore): garantem exclusão mútua na memória compartilhada (gshm) para evitar condições de corrida.
o
Eventos (Event): sinalizam threads para parar (stop_event) e controlam loop do supervisor (supervisor_running).
3.
Comunicação entre processos
o
Fila de mensagens (Queue): envia logs e alarmes do processo da máquina para o supervisor.
o
FIFO (named pipe): permite comandos de outro terminal, como status, stop, shutdown.
4.
Memória compartilhada
o
manager.dict() fornece dicionários compartilhados entre processos.
o
Protegida por semáforos para leituras/escritas seguras.
5.
Simulação de condições de corrida
o
race_mode = True desativa semáforos para permitir experimentos de concorrência.
o
Demonstra necessidade de exclusão mútua em cenários multi-threaded/multi-processos.
Esse compilado cobre:
•
Todos os imports.
•
Variáveis globais e objetos.
•
Semáforos, filas e eventos.
•
Todas as funções do código.
•
Conceitos de concorrência, sincronização, IPC e memória compartilhada aplicados.
Explicação com mais detalhes:
1. Imports
import os
import sys
import time
import signal
import random
import threading
from multiprocessing import Process, Manager, Semaphore, Queue, Event, current_process
•
os: interações com o sistema operacional, usado para criar/remover FIFO (os.mkfifo, os.unlink) e verificar existência de arquivos (os.path.exists).
•
sys: usado para mensagens de erro em stderr.
•
time: fornece funções de tempo como sleep e time.time() (timestamp atual).
•
signal: captura sinais do sistema (ex: Ctrl+C → SIGINT) para desligamento seguro.
•
random: gera números aleatórios para simular leituras de sensores.
•
threading: cria threads, eventos e fornece sincronização dentro do mesmo processo.
•
multiprocessing:
o
Process: cria processos independentes.
o
Manager: cria objetos compartilhados entre processos (dict, list).
o
Semaphore: semáforo para exclusão mútua entre processos.
o
Queue: fila de mensagens entre processos.
o
Event: evento para sincronização entre threads e processos.
o
current_process: retorna informações do processo atual.
2. Variáveis globais e objetos compartilhados
Configurações
FIFO_PATH = "/tmp/miniscada_cmd_fifo"
NUM_MACHINES = 3
NUM_SENSORS = 3
•
FIFO_PATH: caminho do FIFO usado para enviar comandos ao supervisor de outro terminal.
•
NUM_MACHINES: define quantos processos de máquina serão criados.
•
NUM_SENSORS: define quantos sensores cada máquina terá.
Memória compartilhada (gshm) e manager
manager = Manager()
gshm = manager.dict()
for i in range(NUM_MACHINES):
gshm[i] = manager.dict({
"id": i,
"alive": True,
"sensors": [0.0 for _ in range(NUM_SENSORS)],
"alarm": False,
"race_mode": False,
"last_update": time.time()
})
•
manager cria estruturas de dados compartilhadas entre processos.
•
gshm: dicionário global compartilhado com chaves para cada máquina (0,1,2) e valores sendo outro dicionário:
o
id: identificador da máquina.
o
alive: True se o processo da máquina está rodando.
o
sensors: lista com leituras dos sensores.
o
alarm: flag de alarme que indica valor alto de sensor.
o
race_mode: quando True, semáforos não são usados para testes de concorrência.
o
last_update: timestamp da última leitura atualizada.
Semáforos
semaphores = [Semaphore(1) for _ in range(NUM_MACHINES)]
•
Cada máquina tem um semáforo próprio para proteger a escrita/leitura da memória compartilhada.
•
Evita condições de corrida quando múltiplas threads/processos acessam gshm.
Fila de mensagens e eventos
mq = Queue(maxsize=100)
supervisor_running = Event()
supervisor_running.set()
machine_procs = [None] * NUM_MACHINES
•
mq: fila de mensagens compartilhada, usada para logs e notificações de alarmes.
•
supervisor_running: evento global que controla se o supervisor está ativo.
•
machine_procs: lista para armazenar objetos Process das máquinas.
3. Função utilitária
def now_str():
t = time.localtime()
return f"{t.tm_hour:02d}:{t.tm_min:02d}:{t.tm_sec:02d}"
•
Retorna hora atual no formato HH:MM:SS para logs.
4. Funções das máquinas
4.1 sensor_thread_fn
def sensor_thread_fn(machine_id: int, stop_event: threading.Event):
rnd = random.Random()
rnd.seed(time.time() + machine_id + threading.get_ident())
while not stop_event.is_set():
reading = 20.0 + rnd.random() * 25.0
sensor_idx = rnd.randrange(NUM_SENSORS)
race = gshm[machine_id]["race_mode"]
if not race:
semaphores[machine_id].acquire()
sensors = gshm[machine_id]["sensors"]
sensors[sensor_idx] = reading
gshm[machine_id]["sensors"] = sensors
gshm[machine_id]["last_update"] = time.time()
if not race:
semaphores[machine_id].release()
if reading > 35.0:
gshm[machine_id]["alarm"] = True
try:
mq.put_nowait(f"{now_str()} MACHINE[{machine_id}] SENSOR[{sensor_idx}] HIGH ({reading:.2f})")
except:
pass
time.sleep(0.2 + rnd.random() * 0.6)
•
Cria leituras aleatórias entre 20 e 45 para os sensores.
•
Atualiza memória compartilhada (gshm) protegida por semáforo se race_mode=False.
•
Se o valor exceder 35, ativa alarm e envia mensagem para fila mq.
•
stop_event permite encerrar a thread de forma segura.
4.2 monitor_thread_fn
def monitor_thread_fn(machine_id: int, stop_event: threading.Event):
while not stop_event.is_set():
time.sleep(1.0)
race = gshm[machine_id]["race_mode"]
if not race:
semaphores[machine_id].acquire()
alarm = gshm[machine_id]["alarm"]
if alarm:
gshm[machine_id]["alarm"] = False
try:
mq.put_nowait(f"{now_str()} MACHINE[{machine_id}] LOCAL_MONITOR: alarm detected")
except:
pass
if not race:
semaphores[machine_id].release()
•
Thread que verifica periodicamente alarmes locais.
•
Bloqueia semáforo para leitura se race_mode=False.
•
Reseta alarm e envia log à fila mq.
4.3 machine_process_main
def machine_process_main(machine_id: int):
proc_name = current_process().name
stop_event = threading.Event()
sensors = []
for i in range(NUM_SENSORS):
t = threading.Thread(target=sensor_thread_fn, args=(machine_id, stop_event), daemon=True)
t.start()
sensors.append(t)
mon = threading.Thread(target=monitor_thread_fn, args=(machine_id, stop_event), daemon=True)
mon.start()
try:
while True:
time.sleep(1.0)
except KeyboardInterrupt:
pass
finally:
stop_event.set()
for t in sensors:
t.join(timeout=1.0)
mon.join(timeout=1.0)
gshm[machine_id]["alive"] = False
•
Cria threads de sensores e thread de monitoramento para a máquina.
•
Processo permanece vivo até receber SIGTERM ou KeyboardInterrupt.
•
Ao encerrar, sinaliza stop_event para threads e marca alive=False.
5. Funções do supervisor
5.1 logger_thread_fn
def logger_thread_fn(stop_event: threading.Event):
while not stop_event.is_set() or not mq.empty():
try:
msg = mq.get(timeout=0.5)
print(f"[MQ LOG] {msg}")
except:
pass
•
Lê a fila de mensagens (mq) e imprime no terminal.
•
Garante que mensagens não sejam perdidas no encerramento.
5.2 fifo_thread_fn
def fifo_thread_fn(stop_event: threading.Event):
try:
if not os.path.exists(FIFO_PATH):
os.mkfifo(FIFO_PATH)
except FileExistsError:
pass
while not stop_event.is_set():
try:
with open(FIFO_PATH, "r") as f:
line = f.readline().strip()
if line == "status":
# imprime estado das máquinas
elif line.startswith("race "):
# alterna race_mode
elif line.startswith("stop "):
# termina processo da máquina
elif line == "shutdown":
# encerra supervisor e máquinas
except Exception:
time.sleep(0.1)
try:
if os.path.exists(FIFO_PATH):
os.unlink(FIFO_PATH)
except:
pass
•
Cria e lê FIFO para receber comandos de outro terminal.
•
Comandos: status, race <id>, stop <id>, shutdown.
•
Bloqueia semáforos para leituras de memória compartilhada quando necessário.
•
Remove FIFO ao encerrar.
5.3 main()
def main():
print("MiniSCADA supervisor starting...")
def handle_sigint(signum, frame):
print("SIGINT received, shutting down...")
supervisor_running.clear()
signal.signal(signal.SIGINT, handle_sigint)
for i in range(NUM_MACHINES):
p = Process(target=machine_process_main, args=(i,), name=f"machine-{i}")
p.start()
machine_procs[i] = p
gshm[i]["alive"] = True
stop_event = threading.Event()
logger_thread = threading.Thread(target=logger_thread_fn, args=(stop_event,), daemon=True)
fifo_thread = threading.Thread(target=fifo_thread_fn, args=(stop_event,), daemon=True)
logger_thread.start()
fifo_thread.start()
try:
while supervisor_running.is_set():
for i in range(NUM_MACHINES):
race = gshm[i]["race_mode"]
if not race:
semaphores[i].acquire()
if gshm[i]["alarm"]:
try:
mq.put_nowait(f"{now_str()} SUPERVISOR: MACHINE[{i}] reported alarm")
except:
pass
gshm[i]["alarm"] = False
if not race:
semaphores[i].release()
time.sleep(1.0)
except KeyboardInterrupt:
print("KeyboardInterrupt in supervisor main loop")
finally:
stop_event.set()
for p in machine_procs:
if p is not None and p.is_alive():
p.terminate()
for p in machine_procs:
if p is not None:
p.join(timeout=2.0)
logger_thread.join(timeout=2.0)
try:
if os.path.exists(FIFO_PATH):
os.unlink(FIFO_PATH)
except:
pass
print("Supervisor cleaned up. Bye.")
•
Função principal do supervisor:
o
Captura SIGINT para desligamento seguro.
o
Cria processos das máquinas (machine_process_main).
o
Cria threads logger e fifo.
o
Loop principal verifica alarmes e envia para mq.
o
Bloqueia semáforos para leituras seguras.
o
Ao encerrar: termina processos, threads, remove FIFO.
6. Conceitos aplicados no código
1.
Concorrência
o
Cada máquina roda em processo próprio.
o
Cada processo possui threads internas (sensores e monitoramento).
2.
Sincronização
o
Semáforos: exclusão mútua para leitura/escrita em gshm.
o
Eventos: sinalizam threads e processos para encerrar (stop_event, supervisor_running).
3.
Comunicação entre processos
o
Fila de mensagens: logs e alarmes.
o
FIFO (named pipe): comandos externos para supervisor.
4.
Memória compartilhada
o
Manager.dict() fornece dicionários compartilhados entre processos.
o
Protegida por semáforos para evitar condições de corrida.
5.
Simulação de condições de corrida
o
race_mode=True desativa semáforos para testar concorrência.
