from pathlib import Path
from datetime import datetime
import time
import traceback

class PhaseLogger:

    def __init__(self, log_directory, file_name="log"):

        Path(log_directory).mkdir(
            parents=True,
            exist_ok=True
        )

        timestamp = datetime.now().strftime(
            "%Y%m%d_%H%M%S"
        )

        self.log_file = (
            Path(log_directory)
            / f"{file_name}_{timestamp}.log"
        )

        print(f"Log File: {self.log_file}")

        self.process_start_time = time.time()

        self.phase_no = 0
        self.phase_name = None
        self.phase_start_time = None

        self._write("=" * 80)
        self._write(
            f"PROCESS STARTED : {datetime.now()}"
        )
        self._write("=" * 80)

    def _write(self, text):

        with open(
            self.log_file,
            "a",
            encoding="utf-8"
        ) as f:
            f.write(text + "\n")

    def _timestamp(self):

        return datetime.now().strftime(
            "%Y-%m-%d %H:%M:%S"
        )

    def start_phase(self, phase_name):

        if self.phase_start_time:
            self._end_current_phase()

        self.phase_no += 1
        self.phase_name = phase_name
        self.phase_start_time = time.time()

        self._write("")
        self._write("=" * 80)
        self._write(
            f"PHASE {self.phase_no} : {phase_name}"
        )
        self._write(
            f"START : {self._timestamp()}"
        )
        self._write("=" * 80)

    def _end_current_phase(self):

        total_seconds = int(
            time.time()
            - self.phase_start_time
        )

        hours, remainder = divmod(
            total_seconds,
            3600
        )

        minutes, seconds = divmod(
            remainder,
            60
        )

        self._write("")
        self._write(
            f"PHASE {self.phase_no} COMPLETE"
        )
        self._write(
            f"DURATION : {hours:02d}h {minutes:02d}m {seconds:02d}s"
        )
        self._write("")

    def log(self, tag:str, message:str):
        self._write(
            f"[{tag.upper()}]    [P{self.phase_no}] "
            f"{self._timestamp()} | {message}"
        )
         
    def header(self, message):

        self._write("")
        self._write("#" * 80)
        self._write(f"HEADER : {message}")
        self._write("#" * 80)

    def info(self, message):

        self._write(
            f"[INFO]    [P{self.phase_no}] "
            f"{self._timestamp()} | {message}"
        )

    def warning(self, message):

        self._write(
            f"[WARNING]    [P{self.phase_no}] "
            f"{self._timestamp()} | {message}"
        )

    def alert(self, message):

        self._write(
            f"[ALERT]   [P{self.phase_no}] "
            f"{self._timestamp()} | {message}"
        )

    def meta(self, message):

        self._write(
            f"[META] "
            f"{self._timestamp()} | {message}"
        )

    def success(self, message):

        self._write(
            f"[SUCCESS] [P{self.phase_no}] "
            f"{self._timestamp()} | {message}"
        )

    def item(self, item_id, message):

        self._write(
            f"[ITEM]    [P{self.phase_no}] "
            f"[{item_id}] "
            f"{self._timestamp()} | {message}"
        )

    def error(self, message, exception=None, item_id=None):

        prefix = (
            f"[ERROR]   [P{self.phase_no}]"
        )

        if item_id:
            prefix += f" [{item_id}]"

        self._write(
            f"{prefix} "
            f"{self._timestamp()} | "
            f"{message}"
        )

        if exception:

            self._write(
                f"EXCEPTION : {exception}"
            )

            self._write(
                traceback.format_exc()
            )

    def close(self):

        if self.phase_start_time:
            self._end_current_phase()

        total_seconds = int(
            time.time()
            - self.process_start_time
        )

        hours, remainder = divmod(
            total_seconds,
            3600
        )

        minutes, seconds = divmod(
            remainder,
            60
        )

        self._write("")
        self._write("=" * 80)
        self._write(
            f"PROCESS FINISHED : "
            f"{self._timestamp()}"
        )
        self._write(
            f"DURATION : {hours:02d}h {minutes:02d}m {seconds:02d}s"
        )
        self._write("=" * 80)