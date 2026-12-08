"""Bounded IPC with direct child reaping and per-process resource usage."""
import multiprocessing
import os
import signal
import time
import traceback


class Child:
    def __init__(self, target, *args):
        self.channel, peer = multiprocessing.Pipe()
        self.pid = os.fork()
        if self.pid == 0:
            self.channel.close()
            code = 0
            try:
                target(peer, *args)
            except BaseException:
                traceback.print_exc()
                code = 1
            finally:
                peer.close()
                os._exit(code)
        peer.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        if self.pid:
            self.kill()

    def receive(self, phase, deadline):
        if not self.channel.poll(max(0, deadline - time.monotonic())):
            raise TimeoutError(f'PID {self.pid}: timeout at {phase}')
        try:
            return self.channel.recv()
        except EOFError as exc:
            raise RuntimeError(f'PID {self.pid}: exited at {phase}') from exc

    def send(self, message):
        self.channel.send(message)

    def _reaped(self, status, usage):
        self.pid = None
        self.channel.close()
        return os.waitstatus_to_exitcode(status), usage

    def wait(self, deadline):
        while time.monotonic() < deadline:
            pid, status, usage = os.wait4(self.pid, os.WNOHANG)
            if pid:
                return self._reaped(status, usage)
            time.sleep(0.005)
        raise TimeoutError(f'PID {self.pid}: timeout waiting for exit')

    def kill(self):
        os.kill(self.pid, signal.SIGKILL)
        _, status, usage = os.wait4(self.pid, 0)
        return self._reaped(status, usage)


def barrier(peer, phase):
    peer.send(phase)
    if not peer.poll(30) or peer.recv() != 'go':
        raise TimeoutError(f'worker barrier {phase}')
