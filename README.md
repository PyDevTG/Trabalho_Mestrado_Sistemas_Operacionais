
1. Imports
import os
import sys
import time
import signal
import random
import threading
from multiprocessing import Process, Manager, Semaphore, Queue, Event, current_process

os: interações com o sistema operacional, usado para criar/remover FIFO (os.mkfifo, os.unlink) e verificar existência de arquivos (os.path.exists).

sys: usado para mensagens de erro em stderr.

time: fornece funções de tempo como sleep e time.time() (timestamp atual).

signal: captura sinais do sistema (ex: Ctrl+C → SIGINT) para desligamento seguro.

random: gera números aleatórios para simular leituras de sensores.

threading: cria threads, eventos e fornece sincronização dentro do mesmo processo.

multiprocessing:

Process: cria processos independentes.

Manager: cria objetos compartilhados entre processos (dict, list).

Semaphore: semáforo para exclusão mútua entre processos.

Queue: fila de mensagens entre processos.

Event: evento para sincronização entre threads e processos.

current_process: retorna informações do processo atual.

2. Variáveis globais e objetos compartilhados
Configurações
FIFO_PATH = "/tmp/miniscada_cmd_fifo"
NUM_MACHINES = 3
NUM_SENSORS = 3

FIFO_PATH: caminho do FIFO usado para enviar comandos ao supervisor de outro terminal.

NUM_MACHINES: define quantos processos de máquina serão criados.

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

manager cria estruturas de dados compartilhadas entre processos.

gshm: dicionário global compartilhado com chaves para cada máquina (0,1,2) e valores sendo outro dicionário:

id: identificador da máquina.

alive: True se o processo da máquina está rodando.

sensors: lista com leituras dos sensores.

alarm: flag de alarme que indica valor alto de sensor.

race_mode: quando True, semáforos não são usados para testes de concorrência.

last_update: timestamp da última leitura atualizada.

Semáforos
semaphores = [Semaphore(1) for _ in range(NUM_MACHINES)]

Cada máquina tem um semáforo próprio para proteger a escrita/leitura da memória compartilhada.

Evita condições de corrida quando múltiplas threads/processos acessam gshm.
Fila de mensagens e eventos
mq = Queue(maxsize=100)
supervisor_running = Event()
supervisor_running.set()
machine_procs = [None] * NUM_MACHINES

mq: fila de mensagens compartilhada, usada para logs e notificações de alarmes.

supervisor_running: evento global que controla se o supervisor está ativo.

machine_procs: lista para armazenar objetos Process das máquinas.

3. Função utilitária
def now_str():
t = time.localtime()
return f"{t.tm_hour:02d}:{t.tm_min:02d}:{t.tm_sec:02d}"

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

Cria leituras aleatórias entre 20 e 45 para os sensores.

Atualiza memória compartilhada (gshm) protegida por semáforo se race_mode=False.

Se o valor exceder 35, ativa alarm e envia mensagem para fila mq.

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


Thread que verifica periodicamente alarmes locais.

Bloqueia semáforo para leitura se race_mode=False.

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

Cria threads de sensores e thread de monitoramento para a máquina.

Processo permanece vivo até receber SIGTERM ou KeyboardInterrupt.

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

Lê a fila de mensagens (mq) e imprime no terminal.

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

Cria e lê FIFO para receber comandos de outro terminal.

Comandos: status, race <id>, stop <id>, shutdown.

Bloqueia semáforos para leituras de memória compartilhada quando necessário.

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

Função principal do supervisor:

Captura SIGINT para desligamento seguro.

Cria processos das máquinas (machine_process_main).

Cria threads logger e fifo.

Loop principal verifica alarmes e envia para mq.

Bloqueia semáforos para leituras seguras.

Ao encerrar: termina processos, threads, remove FIFO.

6. Conceitos aplicados no código
1.
Concorrência

Cada máquina roda em processo próprio.

Cada processo possui threads internas (sensores e monitoramento).
2.
Sincronização

Semáforos: exclusão mútua para leitura/escrita em gshm.

Eventos: sinalizam threads e processos para encerrar (stop_event, supervisor_running).
3.
Comunicação entre processos

Fila de mensagens: logs e alarmes.

FIFO (named pipe): comandos externos para supervisor.
4.
Memória compartilhada

Manager.dict() fornece dicionários compartilhados entre processos.

Protegida por semáforos para evitar condições de corrida.
5.
Simulação de condições de corrida

race_mode=True desativa semáforos para testar concorrência.
