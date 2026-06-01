"""
 @Author: jiran
 @Email: jiran214@qq.com
 @FileName: speech_recognition.py
 @DateTime: 2023/5/13 18:21
 @SoftWare: PyCharm
"""
import queue
import threading
import time
import wave

import keyboard
import pyaudio
import speech_recognition as sr

from src.utils.events import UserEvent
from src.utils.log import worker_logger
from src.utils.utils import user_queue

CHUNK = 1024
FORMAT = pyaudio.paInt16
CHANNELS = 1
RATE = 16000
RECORD_SECONDS = 5
WAVE_OUTPUT_FILENAME = "../static/speech/{}.wav"

logger = worker_logger


def speech_recognition_task(stop_event=None):
    if stop_event and stop_event.is_set():
        return

    r = sr.Recognizer()
    wav_path = WAVE_OUTPUT_FILENAME.format(int(time.time()))
    audio = pyaudio.PyAudio()
    stream = None
    sample_width = audio.get_sample_size(FORMAT)

    try:
        stream = audio.open(
            format=FORMAT,
            channels=CHANNELS,
            rate=RATE,
            input=True,
            frames_per_buffer=CHUNK
        )
        frames = []
        print("正在录音...")
        for _ in range(0, int(RATE / CHUNK * RECORD_SECONDS)):
            if stop_event and stop_event.is_set():
                return
            data = stream.read(CHUNK)
            frames.append(data)
        print("录音结束")
    finally:
        if stream is not None:
            stream.stop_stream()
            stream.close()
        audio.terminate()

    if stop_event and stop_event.is_set():
        return

    with wave.open(wav_path, 'wb') as wave_file:
        wave_file.setnchannels(CHANNELS)
        wave_file.setsampwidth(sample_width)
        wave_file.setframerate(RATE)
        wave_file.writeframes(b''.join(frames))

    try:
        audio_file = sr.AudioFile(wav_path)

        with audio_file as source:
            if stop_event and stop_event.is_set():
                return
            audio_data = r.record(source)
            logger.debug('正在请求语音转文字接口recognize_google...')
            text = r.recognize_google(audio_data, language='zh-CN')
            if stop_event and stop_event.is_set():
                return
            print('识别到的文字:', text)
            ue = UserEvent(text, '{}')
            ue.is_high_priority = True
            user_queue.send(ue)
    except sr.UnknownValueError:
        print("无法识别语音")
    except sr.RequestError as e:
        print(f"语音识别服务出错：{e}")


def speech_hotkey_listener(stop_event=None):
    trigger_queue = queue.Queue(maxsize=1)

    def on_hotkey():
        if stop_event and stop_event.is_set():
            return
        try:
            trigger_queue.put_nowait(True)
        except queue.Full:
            pass

    hotkey = keyboard.add_hotkey('ctrl+t', on_hotkey)
    try:
        if stop_event is None:
            keyboard.wait()
            return
        while not stop_event.is_set():
            try:
                trigger_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            speech_recognition_task(stop_event=stop_event)
    finally:
        keyboard.remove_hotkey(hotkey)


if __name__ == '__main__':
    t = threading.Thread(target=speech_hotkey_listener)
    t.start()
