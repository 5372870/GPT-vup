"""
 @Author: jiran
 @Email: jiran214@qq.com
 @FileName: main.py
 @DateTime: 2023/4/23 13:19
 @SoftWare: PyCharm
"""
import threading
import time
import schedule


from src import config
from src.utils.prompt_temple import get_schedule_task
from src.utils.events import UserEvent
from src.utils.utils import worker_logger
from src.rooms.bilibili import BlLiveRoom
from src.rooms.douyin import dy_connect

from src.utils.utils import user_queue, NewEventLoop
from src.core.vup import VtuBer
from bilibili_api import sync


logger = worker_logger


class ManagedThread(threading.Thread):

    def __init__(self, *args, stop_callback=None, **kwargs):
        super().__init__(*args, **kwargs)
        self._stop_callback = stop_callback

    def stop(self):
        if callable(self._stop_callback):
            self._stop_callback()


# Define the producer function
def bl_producer():
    r = BlLiveRoom()
    r.connect()


def dy_producer():
    t_loop = NewEventLoop()
    t_loop.run(dy_connect())


class UserProducer:

    def __init__(self, stop_event=None, poll_interval=2):
        self.run_funcs = []
        self.child_threads = []
        self.stop_event = stop_event or threading.Event()
        self.poll_interval = poll_interval

    def stop(self):
        self.stop_event.set()

    def send_user_event_2_queue(self, task):
        if user_queue.event_queue.empty():
            ue = UserEvent(*task)
            ue.is_high_priority = True
            user_queue.send(ue)

    def create_schedule(self):
        if self.stop_event.wait(30):
            return None
        schedule.clear()
        schedule.every(5).minutes.do(
            self.send_user_event_2_queue, get_schedule_task()
        )
        return schedule

    def start_speech_listener(self):
        try:
            from src.modules.speech_rec import speech_hotkey_listener
        except ImportError:
            raise 'Please run pip install pyaudio speech_recognition keyboard'

        speech_thread = threading.Thread(
            target=speech_hotkey_listener,
            args=(self.stop_event,),
            name='speech_hotkey_listener'
        )
        speech_thread.start()
        self.child_threads.append(speech_thread)

    def join_children(self):
        for child_thread in self.child_threads:
            child_thread.join()

    def run(self):
        try:
            if config.speech_plugin:
                self.start_speech_listener()
            if config.schedule_plugin:
                schedule_obj = self.create_schedule()
                if schedule_obj:
                    self.run_funcs.append(schedule_obj.run_pending)
            if not self.run_funcs and not self.child_threads:
                return
            while not self.stop_event.is_set():
                for run_fun in self.run_funcs:
                    run_fun()
                    if self.stop_event.is_set():
                        break
                self.stop_event.wait(self.poll_interval)
        finally:
            self.stop_event.set()
            if config.schedule_plugin:
                schedule.clear()
            self.join_children()


# Define the consumer function
def consumer():
    while True:
        t0 = time.time()
        event = user_queue.recv()
        if not event:
            time.sleep(1)
            logger.debug('consumer waiting')
            continue

        worker = VtuBer(event)
        try:
            worker.run()
            logger.debug(f'worker耗时:{time.time() - t0}')
        except Exception as e:
            raise e


def start_thread(worker_name):
    worker_map = {
        'bl_producer': bl_producer,
        'dy_producer': dy_producer,
        'consumer': consumer
    }
    if worker_name == 'user_producer':
        worker = UserProducer()
        thread = ManagedThread(
            target=worker.run,
            stop_callback=worker.stop,
            name=worker_name
        )
    else:
        if worker_name not in worker_map:
            raise '不存在...'
        thread = ManagedThread(target=worker_map[worker_name], name=worker_name)

    thread.start()
    return thread


if __name__ == '__main__':
    t = start_thread('bl_producer')
    start_thread('consumer')
    t.join()
