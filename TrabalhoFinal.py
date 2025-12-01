#!/usr/bin/env python3
"""
miniscada.py

Mini-SCADA em Python (multiprocessing + threading)

Como usar:
  python3 miniscada.py

Em outro terminal (enquanto roda):
  echo status > /tmp/miniscada_cmd_fifo
  echo race 1 > /tmp/miniscada_cmd_fifo
  echo stop 0 > /tmp/miniscada_cmd_fifo
  echo shutdown > /tmp/miniscada_cmd_fifo

Requisitos: Python 3.8+ (usa apenas stdlib)
"""

import os
import sys
import time
import signal
import random
import threading
from multiprocessing import Process, Semaphore, Event, Queue, Manager, current_process

FIFO_PATH = "/tmp/miniscada_cmd_fifo"
NUM_MACHINES = 3
NUM_SENSORS = 3

# ---------------- shared state ----------------
manager = Manager()
# global shared structure: dict of machines
gshm = manager.dict()  # each entry: id -> dict { alive, sensors(list), alarm, race_mode, last_update }
for i in range(NUM_MACHINES):
    gshm[i] = manager.dict({
        "id": i,
        "alive": True,
        "sensors": [0.0 for _ in range(NUM_SENSORS)],
        "alarm": False,
        "race_mode": False,
        "last_update": time.time()
    })

# semaphores: a semaphore per machine (process-shared)
semaphores = [Semaphore(1) for _ in range(NUM_MACHINES)]

# message queue for logs/alarms (multiprocessing safe)
mq = Queue(maxsize=100)

# supervisor running event
supervisor_running = Event()
supervisor_running.set()

# store machine processes
machine_procs = [None] * NUM_MACHINES

# ---------------- utilities ----------------
def now_str():
    t = time.localtime()
    return f"{t.tm_hour:02d}:{t.tm_min:02d}:{t.tm_sec:02d}"

# ---------------- machine internal code ----------------
def sensor_thread_fn(machine_id: int, stop_event: threading.Event):
    """Sensor thread: generates readings and writes to shared memory."""
    rnd = random.Random()  # per-thread RNG
    rnd.seed(time.time() + machine_id + threading.get_ident())
    while not stop_event.is_set():
        reading = 20.0 + rnd.random() * 25.0  # 20.0 .. 45.0
        sensor_idx = rnd.randrange(NUM_SENSORS)

        # check race mode in shared memory
        race = gshm[machine_id]["race_mode"]

        if not race:
            # protect with semaphore (process-shared)
            semaphores[machine_id].acquire()

        # write shared memory
        # note: Manager dict/list operations are proxied; this simulates SHM
        sensors = gshm[machine_id]["sensors"]
        sensors[sensor_idx] = reading
        gshm[machine_id]["sensors"] = sensors  # write-back (Manager proxies)
        gshm[machine_id]["last_update"] = time.time()

        if not race:
            semaphores[machine_id].release()

        # check threshold -> alarm
        if reading > 35.0:
            gshm[machine_id]["alarm"] = True
            # enqueue a log message to supervisor
            try:
                mq.put_nowait(f"{now_str()} MACHINE[{machine_id}] SENSOR[{sensor_idx}] HIGH ({reading:.2f})")
            except:
                pass

        # notify monitor by simple event (we don't use condvars across processes in stdlib)
        time.sleep(0.2 + rnd.random() * 0.6)

def monitor_thread_fn(machine_id: int, stop_event: threading.Event):
    """Monitor thread: checks for alarm flag and notifies supervisor via mq."""
    while not stop_event.is_set():
        # poll alarm periodically
        time.sleep(1.0)
        # protect read by semaphore unless in race mode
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

def machine_process_main(machine_id: int):
    """Entry point for each machine process. Spawns sensor/monitor threads."""
    proc_name = current_process().name
    # local stop event for threads
    stop_event = threading.Event()

    # start sensor threads
    sensors = []
    for i in range(NUM_SENSORS):
        t = threading.Thread(target=sensor_thread_fn, args=(machine_id, stop_event), daemon=True)
        t.start()
        sensors.append(t)

    # start monitor thread
    mon = threading.Thread(target=monitor_thread_fn, args=(machine_id, stop_event), daemon=True)
    mon.start()

    # The process stays alive until it receives SIGTERM (or parent terminates it).
    # We set default SIGTERM behavior so terminate() kills process.
    # Alternatively, we can wait on an Event from supervisor via Manager, but terminate() is simpler.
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
        # mark not alive
        gshm[machine_id]["alive"] = False
        return

# ---------------- supervisor threads ----------------
def logger_thread_fn(stop_event: threading.Event):
    """Thread to print messages from the message queue."""
    while not stop_event.is_set() or not mq.empty():
        try:
            msg = mq.get(timeout=0.5)
            print(f"[MQ LOG] {msg}")
        except:
            pass

def fifo_thread_fn(stop_event: threading.Event):
    """Thread that listens to the FIFO for commands."""
    # make FIFO if not exists
    try:
        if not os.path.exists(FIFO_PATH):
            os.mkfifo(FIFO_PATH)
    except FileExistsError:
        pass
    except Exception as e:
        print("Failed to create FIFO:", e, file=sys.stderr)
        return

    while not stop_event.is_set():
        try:
            # open blocks until a writer writes to FIFO
            with open(FIFO_PATH, "r") as f:
                line = f.readline()
                if not line:
                    continue
                line = line.strip()
                if line == "status":
                    print("[CMD] status requested")
                    for i in range(NUM_MACHINES):
                        # read protected by semaphore if not in race mode
                        race = gshm[i]["race_mode"]
                        if not race:
                            semaphores[i].acquire()
                        data = gshm[i]
                        sensors = list(data["sensors"])
                        print(f"Machine {i}: alive={data['alive']} race={data['race_mode']} last_update={time.ctime(data['last_update'])} sensors={sensors}")
                        if not race:
                            semaphores[i].release()
                elif line.startswith("race "):
                    try:
                        mid = int(line.split()[1])
                        if 0 <= mid < NUM_MACHINES:
                            gshm[mid]["race_mode"] = not gshm[mid]["race_mode"]
                            print(f"[CMD] machine {mid} race_mode set to {gshm[mid]['race_mode']}")
                        else:
                            print("[CMD] invalid race id")
                    except:
                        print("[CMD] malformed race command")
                elif line.startswith("stop "):
                    try:
                        mid = int(line.split()[1])
                        if 0 <= mid < NUM_MACHINES and machine_procs[mid] is not None:
                            print(f"[CMD] stopping machine {mid}")
                            machine_procs[mid].terminate()
                        else:
                            print("[CMD] invalid stop id")
                    except:
                        print("[CMD] malformed stop command")
                elif line == "shutdown":
                    print("[CMD] shutdown requested")
                    stop_event.set()
                    supervisor_running.clear()
                    # signal machines to stop
                    for p in machine_procs:
                        if p is not None:
                            p.terminate()
                else:
                    print(f"[CMD] unknown: {line}")
        except Exception:
            time.sleep(0.1)

    # cleanup FIFO file at exit
    try:
        if os.path.exists(FIFO_PATH):
            os.unlink(FIFO_PATH)
    except:
        pass

# ---------------- main supervisor (process) ----------------
def main():
    print("MiniSCADA supervisor starting...")
    # handle SIGINT gracefully
    def handle_sigint(signum, frame):
        print("SIGINT received, shutting down...")
        supervisor_running.clear()
    signal.signal(signal.SIGINT, handle_sigint)

    # spawn machine processes
    for i in range(NUM_MACHINES):
        p = Process(target=machine_process_main, args=(i,), name=f"machine-{i}")
        p.start()
        machine_procs[i] = p
        gshm[i]["alive"] = True

    # start logger and fifo threads in supervisor
    stop_event = threading.Event()
    logger_thread = threading.Thread(target=logger_thread_fn, args=(stop_event,), daemon=True)
    fifo_thread = threading.Thread(target=fifo_thread_fn, args=(stop_event,), daemon=True)
    logger_thread.start()
    fifo_thread.start()

    # supervisor main loop: check local alarms and forward
    try:
        while supervisor_running.is_set():
            for i in range(NUM_MACHINES):
                race = gshm[i]["race_mode"]
                if not race:
                    semaphores[i].acquire()
                if gshm[i]["alarm"]:
                    # forward alarm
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
        print("Supervisor initiating shutdown...")
        # tell other threads to stop
        stop_event.set()
        # terminate machine processes
        for p in machine_procs:
            if p is not None and p.is_alive():
                p.terminate()
        # wait for processes to exit
        for p in machine_procs:
            if p is not None:
                p.join(timeout=2.0)
        # make sure logger drains queue
        logger_thread.join(timeout=2.0)
        # cleanup FIFO
        try:
            if os.path.exists(FIFO_PATH):
                os.unlink(FIFO_PATH)
        except:
            pass
        print("Supervisor cleaned up. Bye.")

if __name__ == "__main__":
    main()
