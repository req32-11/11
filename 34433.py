import tkinter as tk
from tkinter import ttk, messagebox, filedialog
import webbrowser
import threading
import requests
from datetime import datetime
import os
from urllib.parse import urlparse
import subprocess
import sys


class DownloadManager:
    """
    下载管理器主类，提供图形界面进行多任务下载管理
    """

    def __init__(self, root):
        self.root = root
        self.active_tasks = set() # 存储正在运行的任务
        self.root.title("Python下载管理器")
        # 下载保存路径
        self.save_path = os.path.expanduser("~/Downloads")

        # 创建界面组件
        self.create_widgets()

        # 初始化任务计数器（仅用于显示）
        self.task_counter = 0

    def create_widgets(self):
        """创建并布局所有界面组件"""
        input_frame = ttk.Frame(self.root)
        input_frame.pack(pady=10, fill=tk.X)

        # URL输入框
        self.url_entry = ttk.Entry(input_frame, width=60)
        self.url_entry.pack(side=tk.LEFT, padx=5)

        # 浏览器按钮
        ttk.Button(
            input_frame,
            text="浏览器",
            command=self.open_in_browser,
            width=12
        ).pack(side=tk.LEFT, padx=5)

        # 添加下载按钮
        ttk.Button(
            input_frame,
            text="添加下载",
            command=self.add_download_task,
            width=12
        ).pack(side=tk.LEFT, padx=5)

        # 路径选择按钮
        ttk.Button(
            input_frame,
            text="选择路径",
            command=self.select_save_path,
            width=12
        ).pack(side=tk.LEFT, padx=5)

        # 迅雷按钮
        ttk.Button(
            input_frame,
            text="迅雷",
            command=self.Thunder,
            width=12
        ).pack(side=tk.LEFT, padx=5)

        # 删除按钮
        ttk.Button(
            input_frame,
            text="删除",
            command=self.erte,
            width=12
        ).pack(side=tk.LEFT, padx=5)

        # 退出按钮
        ttk.Button(
            input_frame,
            text="退出",
            command=self.on_closing,
            width=12
        ).pack(side=tk.RIGHT, padx=5)

        # 下载任务列表
        columns = ("ID", "创建时间", "文件名", "状态", "进度")
        self.tree = ttk.Treeview(
            self.root,
            columns=columns, # 列
            show="headings", # 不显示复选框
            selectmode="browse" # 单击行时，不选中行
        )

        # 设置列属性
        for col in columns:
            self.tree.heading(col, text=col, anchor=tk.W)
            self.tree.column(col, width={
                "ID": 40,
                "创建时间": 150,
                "文件名": 300,
                "状态": 100,
                "进度": 100
            }[col])

        self.tree.pack(fill=tk.BOTH, expand=True, padx=5, pady=5)

    def open_in_browser(self):
        """在默认浏览器中打开当前输入框中的链接"""
        url = self.url_entry.get()
        if url:
            try:
                webbrowser.open(url)
            except Exception as e:
                messagebox.showerror("错误", f"无法打开链接: {str(e)}")

    def select_save_path(self):
        """弹出对话框让用户选择下载保存路径"""
        path = filedialog.askdirectory()
        if path:
            self.save_path = path
            messagebox.showinfo("保存路径", f"文件将保存到: {self.save_path}")

    def add_download_task(self):
        """添加一个新的下载任务"""
        url = self.url_entry.get().strip()
        if not url:
            messagebox.showwarning("警告", "请输入下载链接")
            return

        try:
            parsed_url = urlparse(url)
            filename = os.path.basename(parsed_url.path)
            if not filename:
                filename = f"download_{datetime.now().strftime('%Y%m%d%H%M%S')}"
        except (AttributeError, ValueError):
            filename = f"download_{datetime.now().strftime('%Y%m%d%H%M%S')}"

        # 生成任务信息
        self.task_counter += 1
        create_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # 插入到任务列表
        item = self.tree.insert(
            "",
            "end",
            values=(self.task_counter, create_time, filename, "等待中", "0%")
        )
        self.active_tasks.add(item)  # 添加到集合中
        # 启动下载线程
        threading.Thread(
            target=self.start_download, #  下载线程
            args=(url, filename, item), # 传递参数给下载线程
            daemon=True # 设置线程为守护线程，确保程序退出时线程也退出
        ).start()

    def start_download(self, url, filename, item):
        """开始下载指定URL的文件"""
        self.update_task_status(item, {"状态": "下载中", "进度": "0%"})

        try:
            request_header= {
                "user-agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36 Edg/136.0.0.0"
                }
            filepath = os.path.join(self.save_path, filename)
            #  发送请求
            response = requests.get(url, request_header,verify=True)
            total_size = int(response.headers.get('content-length', 0))

            downloaded = 0
            with open(filepath, 'wb') as f:
                for chunk in response.iter_content(chunk_size=1024):
                    if chunk:
                        f.write(chunk)
                        downloaded += len(chunk)
                        progress = self.calculate_progress(downloaded, total_size)
                        self.update_task_status(item, {"进度": progress})

            self.update_task_status(item, {"状态": "已完成", "进度": "100%"})

        except Exception as e:
            self.update_task_status(item, {"状态": "错误", "进度": str(e)})
            messagebox.showerror("下载错误", f"下载失败: {str(e)}")

    def calculate_progress(self, downloaded, total_size):
        """计算下载进度"""
        if total_size > 0:
            return f"{downloaded / total_size * 100:.1f}%"
        else:
            return f"{downloaded // 1024}KB"

    def update_task_status(self, item, updates):
        def update():
            if item not in self.active_tasks:
                return  # 如果任务已被删除或取消，则不再更新

            current_values = list(self.tree.item(item, "values"))
            columns = self.tree["columns"]
            for key, value in updates.items():
                if key in columns:
                    idx = columns.index(key)
                    if idx < len(current_values):
                        current_values[idx] = value
            self.tree.item(item, values=current_values)
        self.root.after(0, update)

    def Thunder(self):
        """使用迅雷打开当前链接"""
        url = self.url_entry.get()
        if not url:
            return
        try:
            thunder_path = filedialog.askopenfilename(
                title="选择迅雷安装路径",
                filetypes=[("应用程序", "*.*")]
            )
            if thunder_path:
                subprocess.Popen([thunder_path, url])
        except Exception as e:
            messagebox.showerror("错误", f"无法打开迅雷: {str(e)}")

    def erte(self):
        """删除选中的下载任务"""
        selected_item = self.tree.selection()
        if selected_item:
            self.active_tasks.discard(selected_item[0])  # 从集合中移除
            self.tree.delete(selected_item)
            messagebox.showinfo("删除成功", "下载任务已删除")
        else:
            messagebox.showwarning("警告", "请选择要删除的行")


    def on_closing(self):
        """处理窗口关闭事件"""
        msg = messagebox.askquestion("退出", "确定要退出吗？")
        if msg == "yes":
            sys.exit()
        else:
            return


if __name__ == "__main__":
    root = tk.Tk()
    app = DownloadManager(root)
    root.mainloop()