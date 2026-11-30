import os
import sys
import json
import time
import queue
import threading
import subprocess
from flask import Flask, request, jsonify, Response
from flask_cors import CORS

app = Flask(__name__)
CORS(app, resources={r"/api/*": {"origins": "*"}})

process = None
log_queue = queue.Queue()
process_lock = threading.Lock()
is_running = False


def enqueue_output(stream, prefix=""):
    try:
        for line in iter(stream.readline, ''):
            if line:
                log_queue.put(f"{prefix}{line.rstrip()}")
    except Exception as e:
        log_queue.put(f"[SYSTEM ERROR] {str(e)}")
    finally:
        stream.close()


def monitor_process(proc):
    global is_running, process
    ret_code = proc.wait()
    with process_lock:
        is_running = False
        process = None
    log_queue.put(f"[SYSTEM] Proses bot berhenti dengan exit code: {ret_code}")


@app.route('/', methods=['GET'])
def health():
    return jsonify({
        "service": "DekuuPedia Room Bot API",
        "status": "online"
    })


@app.route('/api/status', methods=['GET'])
def get_status():
    global is_running, process
    with process_lock:
        running = is_running and (process is not None and process.poll() is None)
        pid = process.pid if running else None
    return jsonify({
        "running": running,
        "pid": pid
    })


@app.route('/api/start', methods=['POST'])
def start_process():
    global process, is_running
    data = request.get_json(silent=True) or {}
    args_str = data.get('args', '').strip()

    with process_lock:
        if is_running and process is not None and process.poll() is None:
            return jsonify({"status": "already_running", "message": "Bot sudah berjalan!"}), 400

        base_dir = os.path.dirname(os.path.abspath(__file__))
        main_script = os.path.join(base_dir, 'main.py')

        if not os.path.exists(main_script):
            log_queue.put("[ERROR] File main.py tidak ditemukan!")
            return jsonify({"status": "error", "message": "File main.py tidak ditemukan!"}), 404

        cmd = [sys.executable, '-u', main_script]
        if args_str:
            cmd.extend(args_str.split())

        try:
            env = os.environ.copy()
            env["PYTHONUNBUFFERED"] = "1"
            env["PYTHONIOENCODING"] = "utf-8"

            process = subprocess.Popen(
                cmd,
                cwd=base_dir,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,
                env=env
            )
            is_running = True
            log_queue.put(f"[SYSTEM] Bot dijalankan: {' '.join(cmd)} (PID: {process.pid})")

            t_out = threading.Thread(target=enqueue_output, args=(process.stdout, ""), daemon=True)
            t_err = threading.Thread(target=enqueue_output, args=(process.stderr, "[ERR] "), daemon=True)
            t_mon = threading.Thread(target=monitor_process, args=(process,), daemon=True)

            t_out.start()
            t_err.start()
            t_mon.start()

            return jsonify({"status": "started", "pid": process.pid})
        except Exception as e:
            is_running = False
            process = None
            log_queue.put(f"[SYSTEM ERROR] Gagal menjalankan bot: {str(e)}")
            return jsonify({"status": "error", "message": str(e)}), 500


@app.route('/api/stop', methods=['POST'])
def stop_process():
    global process, is_running
    with process_lock:
        if not is_running or process is None or process.poll() is not None:
            is_running = False
            process = None
            return jsonify({"status": "not_running", "message": "Bot sedang tidak aktif."})

        try:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
            log_queue.put("[SYSTEM] Bot dihentikan.")
            is_running = False
            process = None
            return jsonify({"status": "stopped"})
        except Exception as e:
            return jsonify({"status": "error", "message": str(e)}), 500


@app.route('/api/room/join', methods=['POST'])
def join_room():
    global process, is_running
    data = request.get_json(silent=True) or {}
    room_code = str(data.get('room_code', '')).strip()

    if not room_code:
        return jsonify({"status": "error", "message": "Code room wajib diisi!"}), 400

    with process_lock:
        if not is_running or process is None or process.poll() is not None:
            return jsonify({
                "status": "error",
                "message": "Bot belum aktif. Tekan START BOT terlebih dahulu."
            }), 400

        try:
            process.stdin.write(room_code + "\n")
            process.stdin.flush()
            log_queue.put(f"[ROOM] Mengirim code room ke bot: {room_code}")
            return jsonify({
                "status": "sent",
                "room_code": room_code,
                "message": f"Code room {room_code} dikirim ke bot. Menunggu bot masuk ke room..."
            })
        except Exception as e:
            log_queue.put(f"[SYSTEM ERROR] Gagal mengirim code room: {str(e)}")
            return jsonify({"status": "error", "message": str(e)}), 500


@app.route('/api/input', methods=['POST'])
def send_input():
    global process, is_running
    data = request.get_json(silent=True) or {}
    user_input = data.get('command', '')

    with process_lock:
        if not is_running or process is None or process.poll() is not None:
            return jsonify({"status": "error", "message": "Bot tidak aktif."}), 400

        try:
            process.stdin.write(user_input + "\n")
            process.stdin.flush()
            log_queue.put(f"> {user_input}")
            return jsonify({"status": "sent"})
        except Exception as e:
            return jsonify({"status": "error", "message": str(e)}), 500


@app.route('/api/stream')
def stream_logs():
    def event_stream():
        while True:
            try:
                msg = log_queue.get(timeout=15)
                payload = json.dumps({"line": msg})
                yield f"data: {payload}\n\n"
            except queue.Empty:
                yield ": heartbeat\n\n"

    resp = Response(event_stream(), mimetype="text/event-stream")
    resp.headers["Cache-Control"] = "no-cache"
    resp.headers["X-Accel-Buffering"] = "no"
    return resp


if __name__ == '__main__':
    port = int(os.environ.get("PORT", 5000))
    app.run(host='0.0.0.0', port=port, debug=False, threaded=True)
