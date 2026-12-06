# -*- coding: utf-8 -*-
"""
Python 下载管理器 v2

在原版基础上重写，新增：
  · 多线程分片下载（HTTP Range，默认 6 段）
  · 断点续传（每段进度落盘，重启后接着下）
  · 暂停 / 继续（线程挂起在块边界，不打乱已写入数据）
  · 全局并发数限制（排队机制，默认同时 3 个任务）
  · 任务列表持久化（重启程序自动恢复未完成任务）
  · 服务器不支持 Range 时自动降级为单线程流式下载
  · 失败自动重试（按当前偏移续传，最多 3 次）
  · 速度显示、双击打开文件所在目录

依赖：requests（uv pip install requests）
"""

import json
import os
import re
import subprocess
import sys
import threading
import time
import tkinter as tk
from datetime import datetime
from tkinter import filedialog, messagebox, ttk
from urllib.parse import unquote, urlparse

try:
	import requests
except ImportError:
	print("缺少 requests，请先执行：uv pip install requests")
	sys.exit(1)


# ------------------------------------------------------------------ 配置

DEFAULT_UA = (
	"Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
	"AppleWebKit/537.36 (KHTML, like Gecko) "
	"Chrome/136.0.0.0 Safari/537.36 Edg/136.0.0.0"
)

MAX_CONCURRENT_TASKS = 3      # 同时下载的任务数上限，其余排队
SEGMENT_COUNT = 6             # 每个任务切成几段并发
MIN_SEGMENT_SIZE = 1 << 20    # 小于 1MB 的文件不分片
CHUNK_SIZE = 256 * 1024       # 每段每次读 256KB
UI_INTERVAL = 0.1             # 界面刷新间隔（秒）
STATE_INTERVAL = 2.0          # 断点进度落盘间隔（秒）
CONNECT_TIMEOUT = 10
READ_TIMEOUT = 30
MAX_RETRY = 3

STATE_DIR = os.path.join(os.path.expanduser("~"), ".py_download_manager")
STATE_FILE = os.path.join(STATE_DIR, "tasks.json")

_INVALID_CHARS = re.compile(r'[\x00-\x1f<>:"/\\|?*]')


# ------------------------------------------------------------------ 工具

def human_bytes(n):
	n = float(n or 0)
	for unit in ("B", "KB", "MB", "GB", "TB"):
		if n < 1024 or unit == "TB":
			return f"{int(n)} B" if unit == "B" else f"{n:.1f} {unit}"
		n /= 1024


def sanitize_filename(name, fallback="download"):
	name = _INVALID_CHARS.sub("_", (name or "").strip()).rstrip(" .")
	if not name:
		name = fallback
	stem, ext = os.path.splitext(name)
	if len(name) > 180:
		name = stem[:170] + ext
	return name


def filename_from_response(resp, url):
	cd = resp.headers.get("Content-Disposition", "")
	if cd:
		m = re.search(r"filename\*\s*=\s*([^']*)''([^;]+)", cd, re.I)
		if m:
			try:
				return sanitize_filename(unquote(m.group(2).strip().strip('"'),
				                                 encoding=m.group(1) or "utf-8"))
			except Exception:
				pass
		m = re.search(r'filename\s*=\s*"([^"]+)"', cd, re.I) or \
			re.search(r"filename\s*=\s*([^;]+)", cd, re.I)
		if m:
			return sanitize_filename(unquote(m.group(1).strip().strip('"'))
			                         )
	base = os.path.basename(unquote(urlparse(url).path))
	return sanitize_filename(base, fallback=f"download_{datetime.now():%Y%m%d%H%M%S}")


def unique_path(folder, filename):
	path = os.path.join(folder, filename)
	if not os.path.exists(path):
		return path
	stem, ext = os.path.splitext(filename)
	i = 1
	while True:
		path = os.path.join(folder, f"{stem} ({i}){ext}")
		if not os.path.exists(path):
			return path
		i += 1


# ------------------------------------------------------------------ 数据

class Segment:
	"""一段连续字节区间"""

	__slots__ = ("index", "start", "end", "pos")

	def __init__(self, index, start, end, pos=0):
		self.index = index
		self.start = start
		self.end = end        # 含右端点
		self.pos = pos        # 该段已写入的字节数

	@property
	def size(self):
		return self.end - self.start + 1

	@property
	def remaining(self):
		return self.size - self.pos

	def to_dict(self):
		return {"start": self.start, "end": self.end, "pos": self.pos}

	@classmethod
	def from_dict(cls, index, d):
		return cls(index, int(d["start"]), int(d["end"]), int(d.get("pos", 0)))


class DownloadTask:
	"""一个任务的完整状态"""

	def __init__(self, task_id, url, filename, save_path):
		self.id = task_id
		self.url = url
		self.filename = filename
		self.save_path = save_path
		self.filepath = None       # 最终文件路径
		self.part_path = None      # 正在进行中的 .part
		self.total = 0
		self.range_ok = False
		self.segments = []
		self.stream_pos = 0        # 不支持 Range 时的顺序位置
		self.status = "等待中"
		self.created = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
		self.error = ""
		self.item = None

		self.pause_evt = threading.Event()    # set = 暂停
		self.stop_evt = threading.Event()     # set = 取消
		self.finished = threading.Event()
		self.lock = threading.Lock()
		self.threads = []
		self.speed = 0.0
		self.last_ui = 0.0
		self.last_state = 0.0
		self._sample_time = 0.0
		self._sample_bytes = 0

	# ---- 进度

	@property
	def downloaded(self):
		if self.segments:
			return sum(s.pos for s in self.segments)
		return self.stream_pos

	def reset(self):
		"""断点失效，回到起点"""
		self.segments = []
		self.stream_pos = 0
		self.total = 0
		self.range_ok = False

	def ratio(self):
		if self.total:
			return min(1.0, self.downloaded / self.total)
		return 0.0

	def progress_text(self):
		if self.total:
			return f"{self.ratio() * 100:.1f}%"
		return human_bytes(self.downloaded)

	def size_text(self):
		return human_bytes(self.total) if self.total else "未知"

	# ---- 状态

	def is_active(self):
		return self.status in ("等待中", "排队中", "连接中", "下载中", "已暂停", "失败")

	def is_running(self):
		return self.status in ("等待中", "排队中", "连接中", "下载中")


class DownloadManager:
	COLUMNS = ("ID", "文件名", "大小", "状态", "进度", "速度")

	def __init__(self, root):
		self.root = root
		self.root.title("Python 下载管理器 v2")
		self.root.geometry("1000x520")
		self.root.protocol("WM_DELETE_WINDOW", self.on_closing)

		self.save_path = os.path.expanduser("~/Downloads")
		os.makedirs(self.save_path, exist_ok=True)

		self.tasks = {}                  # id -> DownloadTask
		self.task_counter = 0
		self.user_agent = DEFAULT_UA
		self.slot = threading.Semaphore(MAX_CONCURRENT_TASKS)
		self._state_lock = threading.Lock()

		self.create_widgets()
		self.restore_state()

	# ------------------------------------------------------------- 界面

	def create_widgets(self):
		top = ttk.Frame(self.root)
		top.pack(fill=tk.X, padx=8, pady=(8, 4))

		ttk.Label(top, text="下载地址").pack(side=tk.LEFT)
		self.url_entry = ttk.Entry(top)
		self.url_entry.pack(side=tk.LEFT, fill=tk.X, expand=True, padx=6)
		self.url_entry.bind("<Return>", lambda e: self.add_download_task())

		bar = ttk.Frame(self.root)
		bar.pack(fill=tk.X, padx=8)

		buttons = [
			("浏览器打开", self.open_in_browser, 11),
			("添加下载", self.add_download_task, 10),
			("暂停", self.pause_selected, 8),
			("继续", self.resume_selected, 8),
			("选择路径", self.select_save_path, 10),
			("迅雷下载", self.thunder, 10),
			("删除任务", self.delete_task, 10),
		]
		for text, cmd, width in buttons:
			ttk.Button(bar, text=text, width=width, command=cmd).pack(side=tk.LEFT, padx=(0, 6))

		ttk.Button(bar, text="退出", width=8, command=self.on_closing).pack(side=tk.RIGHT)

		self.tree = ttk.Treeview(self.root, columns=self.COLUMNS,
		                         show="headings", selectmode="browse")
		widths = {"ID": 46, "文件名": 360, "大小": 90,
		          "状态": 90, "进度": 90, "速度": 90}
		for col in self.COLUMNS:
			self.tree.heading(col, text=col, anchor=tk.W)
			self.tree.column(col, width=widths[col], anchor=tk.W)
		self.tree.pack(fill=tk.BOTH, expand=True, padx=8, pady=8)
		self.tree.bind("<Double-1>", self.open_selected_folder)

		self.status_var = tk.StringVar(value=f"保存到：{self.save_path}　|　同时下载 {MAX_CONCURRENT_TASKS} 个，分片 {SEGMENT_COUNT} 段")
		ttk.Label(self.root, textvariable=self.status_var, anchor=tk.W).pack(
			fill=tk.X, padx=8, pady=(0, 8))

	# ------------------------------------------------------------- 持久化

	def _state_snapshot(self):
		"""只保存未完成的任务，已完成的没必要恢复"""
		out = []
		for task in self.tasks.values():
			if task.status in ("已完成", "已取消"):
				continue
			out.append({
				"id": task.id,
				"url": task.url,
				"filename": task.filename,
				"save_path": task.save_path,
				"filepath": task.filepath,
				"total": task.total,
				"status": "已暂停" if task.status in ("下载中", "连接中", "排队中") else task.status,
				"created": task.created,
				"segments": [s.to_dict() for s in task.segments],
			})
		return out

	def save_state(self):
		try:
			os.makedirs(STATE_DIR, exist_ok=True)
			with self._state_lock:
				data = self._state_snapshot()
				tmp = STATE_FILE + ".tmp"
				with open(tmp, "w", encoding="utf-8") as fp:
					json.dump(data, fp, ensure_ascii=False, indent=1)
				os.replace(tmp, STATE_FILE)
		except Exception:
			pass

	def restore_state(self):
		if not os.path.exists(STATE_FILE):
			return
		try:
			with open(STATE_FILE, encoding="utf-8") as fp:
				records = json.load(fp)
		except Exception:
			return

		MAX_RESTORE = 40
		for rec in records[:MAX_RESTORE]:
			try:
				task = DownloadTask(int(rec["id"]), rec["url"],
				                    rec["filename"], rec.get("save_path") or self.save_path)
				task.created = rec.get("created", task.created)
				task.total = int(rec.get("total") or 0)
				task.filepath = rec.get("filepath")
				task.part_path = (task.filepath + ".part") if task.filepath else None
				task.segments = [Segment.from_dict(i, d)
				                 for i, d in enumerate(rec.get("segments") or [])]
				task.status = "已暂停"
				task.id = int(rec["id"])

				# 续传前提：.part 还在，否则重来
				if not task.part_path or not os.path.exists(task.part_path):
					task.segments = []

				self.task_counter = max(self.task_counter, task.id)
				item = self._insert_row(task)
				self.tasks[task.id] = task
			except Exception:
				continue
		if hasattr(self, "status_var"):
			self.status_var.set(f"已恢复 {len(self.tasks)} 个未完成任务，选中后按“继续”接着下")

	# ------------------------------------------------------------- 行操作

	def _insert_row(self, task):
		item = self.tree.insert("", "end", values=(
			task.id, task.filename, task.size_text(),
			task.status, task.progress_text(),
			f"{human_bytes(task.speed)}/s" if task.speed else "—",
		))
		task.item = item
		return item

	def _update(self, task, **fields):
		def apply():
			if not self.tree.exists(task.item):
				return
			values = list(self.tree.item(task.item, "values"))
			for key, value in fields.items():
				if key in self.COLUMNS:
					values[self.COLUMNS.index(key)] = value
			self.tree.item(task.item, values=values)
		self.root.after(0, apply)

	def _status(self, task, status, save=False):
		task.status = status
		self._update(task, 状态=status)
		if save:
			self.save_state()

	# ------------------------------------------------------------- 任务入口

	def add_download_task(self):
		url = self.url_entry.get().strip()
		if not url:
			messagebox.showwarning("警告", "请输入下载链接")
			return
		if not re.match(r"^https?://", url, re.I):
			messagebox.showwarning("警告", "只支持 http / https 链接")
			return

		self.task_counter += 1
		task = DownloadTask(self.task_counter, url,
		                    sanitize_filename(os.path.basename(unquote(urlparse(url).path)),
		                                      fallback=f"download_{self.task_counter}"),
		                    self.save_path)
		task.status = "等待中"
		self.tasks[task.id] = task
		self._insert_row(task)
		self.url_entry.delete(0, tk.END)
		self._launch(task)

	def _launch(self, task):
		task.stop_evt.clear()
		task.finished.clear()
		threading.Thread(target=self._runner, args=(task,), daemon=True).start()

	# ------------------------------------------------------------- 下载核心

	def _runner(self, task):
		"""任务主控：排队 → 探测 → 分片 → 等待 → 收尾"""
		if task.stop_evt.is_set():
			return

		if not self._acquire_slot(task):
			return
		if task.stop_evt.is_set():
			self.slot.release()
			return

		monitor = threading.Thread(target=self._monitor, args=(task,), daemon=True)
		monitor.start()

		try:
			self._status(task, "连接中")

			# 已有分片数据（从磁盘恢复），直接续传
			if not task.segments and not task.stream_pos:
				if not self._probe(task):
					return
				self._prepare_file(task)

			task._sample_time = time.monotonic()
			task._sample_bytes = 0
			self._status(task, "下载中")
			self.save_state()

			if not task.segments:
				# 服务器不支持 Range，顺序流式下载
				self._stream_single(task)
			else:
				self._spawn_segments(task)
				for th in task.threads:
					th.join()
					if task.stop_evt.is_set():
						break

			if task.stop_evt.is_set():
				return

			if task.total and task.downloaded < task.total:
				raise IOError(f"数据不完整：{task.downloaded}/{task.total}")
			self._finish(task)

		except Exception as e:
			if task.stop_evt.is_set():
				return
			task.error = str(e)[:160]
			self._status(task, "失败", save=True)
			self.root.after(0, lambda m=task.error: messagebox.showerror("下载失败", m))
		finally:
			task.finished.set()
			self.slot.release()

	def _acquire_slot(self, task):
		"""抢占并发名额，占不到就排队"""
		if self.slot.acquire(blocking=False):
			return True
		self._status(task, "排队中")
		while True:
			if task.stop_evt.is_set() or self._shutting_down:
				return False
			if self.slot.acquire(timeout=0.2):
				return True

	def _probe(self, task):
		"""探测总大小、是否支持 Range、真实文件名"""
		for attempt in range(2):
			try:
				resp = requests.get(
					task.url,
					headers={"User-Agent": self.user_agent, "Range": "bytes=0-0"},
					stream=True, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
					allow_redirects=True,
				)
				code = resp.status_code
				if code >= 400:
					resp.raise_for_status()

				real = filename_from_response(resp, resp.url)
				if real != task.filename:
					task.filename = real
					self._update(task, 文件名=real)

				if code == 206:
					cr = resp.headers.get("Content-Range", "")
					m = re.search(r"/\s*(\d+)", cr)
					task.total = int(m.group(1)) if m else int(resp.headers.get("Content-Length") or 0)
					task.range_ok = bool(task.total)
				else:
					task.total = int(resp.headers.get("Content-Length") or 0)
					task.range_ok = False
				resp.close()
				if task.total or not task.range_ok:
					return True
				return True
			except Exception as e:
				task.error = str(e)[:160]
				time.sleep(1.5)
		return False

	def _prepare_file(self, task):
		"""确定落盘路径，按总大小预占空间"""
		os.makedirs(task.save_path, exist_ok=True)
		task.filepath = unique_path(task.save_path, task.filename)
		task.filename = os.path.basename(task.filepath)
		task.part_path = task.filepath + ".part"

		self._update(task, 文件名=task.filename, 大小=task.size_text())

		if task.total and task.range_ok:
			task.segments = self._plan_segments(task.total)
			with open(task.part_path, "wb") as fp:
				fp.truncate(task.total)      # 预占大小，各段按偏移写入
		else:
			# 不支持 Range 或大小未知：留空，走顺序流式
			task.segments = []
			task.stream_pos = 0

	def _stream_single(self, task):
		"""顺序下载，适用于不支持 Range / 大小未知的服务器"""
		headers = {"User-Agent": self.user_agent}
		if task.stream_pos:
			headers["Range"] = f"bytes={task.stream_pos}-"

		resp = requests.get(task.url, headers=headers, stream=True,
		                    timeout=(CONNECT_TIMEOUT, READ_TIMEOUT), allow_redirects=True)
		try:
			mode = "ab" if task.stream_pos and resp.status_code == 206 else "wb"
			if mode == "wb":
				task.stream_pos = 0

			with open(task.part_path, mode) as fp:
				for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
					if task.stop_evt.is_set():
						return
					while task.pause_evt.is_set():
						if task.stop_evt.is_set():
							return
						time.sleep(0.05)
					if chunk:
						fp.write(chunk)
						task.stream_pos += len(chunk)
		finally:
			resp.close()

	def _plan_segments(self, total):
		if total < MIN_SEGMENT_SIZE:
			return [Segment(0, 0, total - 1, 0)]

		n = max(1, min(SEGMENT_COUNT, total // MIN_SEGMENT_SIZE))
		size = total // n
		segs = []
		for i in range(n):
			start = i * size
			end = total - 1 if i == n - 1 else (start + size - 1)
			segs.append(Segment(i, start, end, 0))
		return segs

	def _spawn_segments(self, task):
		task.threads = []
		for seg in task.segments:
			if seg.remaining <= 0:
				continue
			th = threading.Thread(target=self._segment_loop, args=(task, seg), daemon=True)
			task.threads.append(th)
			th.start()
		if not task.threads:
			task.threads = []

	def _segment_loop(self, task, seg):
		"""单段下载线程，失败自动按当前偏移重试"""
		retry = 0
		while seg.remaining > 0:
			if task.stop_evt.is_set():
				return
			if task.pause_evt.is_set():
				time.sleep(0.05)
				continue

			start = seg.start + seg.pos
			end = seg.end
			headers = {
				"User-Agent": self.user_agent,
				"Range": f"bytes={start}-{end}",
			}
			try:
				resp = requests.get(task.url, headers=headers, stream=True,
				                    timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
				                    allow_redirects=True)
				if resp.status_code != 206:
					# 服务器没按 Range 回，放弃分片语义
					if resp.status_code == 200 and len(task.segments) == 1:
						pass
					else:
						resp.close()
						raise IOError(f"服务器未返回 206（{resp.status_code}）")

				with open(task.part_path, "r+b") as fp:
					fp.seek(seg.start + seg.pos)
					for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
						if task.stop_evt.is_set():
							resp.close()
							return
						while task.pause_evt.is_set():
							if task.stop_evt.is_set():
								resp.close()
								return
							time.sleep(0.05)
						if not chunk:
							continue
						# 防止服务器多给数据越界
						remain = seg.remaining
						if len(chunk) > remain:
							chunk = chunk[:remain]
						fp.write(chunk)
						seg.pos += len(chunk)
				resp.close()
				retry = 0

			except Exception as e:
				retry += 1
				if task.stop_evt.is_set():
					return
				if retry > MAX_RETRY:
					task.error = str(e)[:160]
					task.stop_evt.set()
					return
				time.sleep(min(2 ** retry, 8))

	def _monitor(self, task):
		"""进度、速度、断点落盘，独立线程按固定节奏刷新"""
		while not task.finished.is_set() and not task.stop_evt.is_set():
			now = time.monotonic()
			time.sleep(UI_INTERVAL)

			downloaded = task.downloaded
			dt = now - task._sample_time
			if dt > 0 and not task.pause_evt.is_set():
				instant = (downloaded - task._sample_bytes) / dt
				task.speed = instant if task.speed == 0 else task.speed * 0.7 + instant * 0.3
			task._sample_time = now
			task._sample_bytes = downloaded

			if now - task.last_ui >= UI_INTERVAL:
				task.last_ui = now
				self._update(task, 进度=task.progress_text(),
				             速度=f"{human_bytes(task.speed)}/s" if task.speed else "—")

			if now - task.last_state >= STATE_INTERVAL:
				task.last_state = now
				self.save_state()

	def _finish(self, task):
		try:
			if os.path.exists(task.part_path):
				os.replace(task.part_path, task.filepath)
		except Exception as e:
			task.error = f"改名失败：{e}"
			self._status(task, "失败", save=True)
			return
		task.speed = 0
		self._status(task, "已完成")
		self._update(task, 进度="100%", 速度="—")
		self.save_state()

	# ------------------------------------------------------------- 用户操作

	def pause_selected(self):
		task = self._selected_task()
		if not task:
			messagebox.showwarning("提示", "请先选中一个任务")
			return
		if task.status not in ("下载中", "连接中", "排队中"):
			return
		task.pause_evt.set()
		task.speed = 0
		self._status(task, "已暂停", save=True)
		self._update(task, 速度="—")

	def resume_selected(self):
		task = self._selected_task()
		if not task:
			messagebox.showwarning("提示", "请先选中一个任务")
			return

		if task.status == "已完成":
			return

		# 已暂停且线程还活着：直接放行
		if task.status == "已暂停" and any(t.is_alive() for t in task.threads):
			task.pause_evt.clear()
			task.speed = 0
			self._status(task, "下载中")
			return

		# 线程已结束（程序重启或失败）：重建续传
		task.pause_evt.clear()
		task.stop_evt.clear()
		task.error = ""
		if task.segments and task.part_path and os.path.exists(task.part_path):
			self._status(task, "连接中")
			self._launch(task)
		else:
			# 无可用断点，从头来
			task.reset()
			self._status(task, "等待中")
			self._launch(task)

	def delete_task(self):
		selected = self.tree.selection()
		if not selected:
			messagebox.showwarning("警告", "请先选中要删除的任务")
			return
		if not messagebox.askyesno("确认", "删除任务会取消下载并清理 .part 临时文件，继续吗？"):
			return

		for item in selected:
			task = next((t for t in self.tasks.values() if t.item == item), None)
			if not task:
				continue
			task.stop_evt.set()
			task.pause_evt.clear()
			if task.part_path and os.path.exists(task.part_path):
				try:
					os.remove(task.part_path)
				except OSError:
					pass
			self.tasks.pop(task.id, None)
			if self.tree.exists(item):
				self.tree.delete(item)
		self.save_state()

	def _selected_task(self):
		sel = self.tree.selection()
		if not sel:
			item = self.tree.focus()
			sel = (item,) if item else ()
		if not sel:
			return None
		return next((t for t in self.tasks.values() if t.item == sel[0]), None)

	def open_selected_folder(self, event=None):
		task = self._selected_task()
		if not task:
			return
		path = task.filepath or task.part_path
		if path and os.path.exists(path):
			try:
				if os.name == "nt":
					subprocess.Popen(["explorer", "/select,", os.path.normpath(path)])
				else:
					subprocess.Popen(["xdg-open", os.path.dirname(path)])
			except Exception as e:
				messagebox.showerror("错误", f"打不开目录：{e}")

	def open_in_browser(self):
		url = self.url_entry.get().strip()
		if not url:
			messagebox.showwarning("提示", "请先输入链接")
			return
		if not re.match(r"^https?://", url, re.I):
			url = "https://" + url
		import webbrowser
		webbrowser.open(url)

	def select_save_path(self):
		path = filedialog.askdirectory(initialdir=self.save_path, title="选择下载保存目录")
		if path:
			self.save_path = path
			self.status_var.set(f"保存到：{self.save_path}")

	def thunder(self):
		url = self.url_entry.get().strip()
		if not url:
			messagebox.showwarning("提示", "请先输入链接")
			return
		candidates = [
			r"C:\Program Files (x86)\Thunder Network\Thunder\Program\Thunder.exe",
			r"C:\Program Files\Thunder Network\Thunder\Program\Thunder.exe",
			os.path.expandvars(r"%LOCALAPPDATA%\Thunder Network\Thunder\Program\Thunder.exe"),
		]
		path = next((p for p in candidates if os.path.exists(p)), None)
		if not path:
			path = filedialog.askopenfilename(title="选择迅雷主程序 Thunder.exe",
			                                  filetypes=[("可执行文件", "*.exe"), ("所有文件", "*.*")])
		if not path:
			return
		try:
			subprocess.Popen([path, url])
		except Exception as e:
			messagebox.showerror("错误", f"无法拉起迅雷：{e}")

	def on_closing(self):
		running = [t for t in self.tasks.values() if t.is_running()]
		if running:
			if not messagebox.askyesno("退出",
			                           f"还有 {len(running)} 个任务在下载。\n"
			                           "退出后进度会存盘，下次打开可以继续，确定退出吗？"):
				return

		self._shutting_down = True
		for task in self.tasks.values():
			task.stop_evt.set()
			task.pause_evt.clear()
		time.sleep(0.25)
		self.save_state()
		self.root.destroy()

	_shutting_down = False


if __name__ == "__main__":
	root = tk.Tk()
	DownloadManager(root)
	root.mainloop()
