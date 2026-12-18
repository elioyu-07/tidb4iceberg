"""Local RustFS-facing no-cache proxy. TCP_INFO counts server TCP payload, not Content-Length.

Linux tcpi_bytes_sent includes HTTP headers and retransmissions; bytes_retrans is
subtracted before subtracting the exact serialized headers. Connection: close,
one response per socket. Successful send() bytes are recorded separately.
No TLS/network/cloud emulation is claimed.
"""
import socket,struct,threading,time
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
class SendTrace:
 def __init__(self,stack,port):
  self.requests=[];self.lock=threading.Lock();self.inflight=0;self.delay_ms=0;trace=self
  class Proxy(BaseHTTPRequestHandler):
   protocol_version='HTTP/1.1'
   def log_message(self,*a):pass
   def do_GET(self):self.relay()
   def do_HEAD(self):self.relay()
   def relay(self):
    with trace.lock:trace.inflight+=1
    t=time.perf_counter();conn=HTTPConnection('127.0.0.1',port,timeout=30);sent=0;headers=0;row={'method':self.command,'object':self.path.split('?')[0],'range':self.headers.get('Range'),'delay_ms':trace.delay_ms}
    try:
     conn.request(self.command,self.path,headers=dict(self.headers.items()));r=conn.getresponse();row.update(status=r.status,declared=int(r.getheader('Content-Length') or 0))
     time.sleep(trace.delay_ms/1000)
     h=(f'HTTP/1.1 {r.status} {r.reason}\r\n'+''.join(f'{k}: {v}\r\n' for k,v in r.getheaders() if k.lower() not in ('transfer-encoding','connection'))+'Connection: close\r\n\r\n').encode('latin1');headers=len(h);self.connection.sendall(h);row['first_byte_ms']=(time.perf_counter()-t)*1000
     if self.command=='GET':
      while b:=r.read(16384):
       view=memoryview(b)
       while view:
        n=self.connection.send(view);sent+=n;view=view[n:]
    except (OSError,TimeoutError) as e:row['terminated']=type(e).__name__
    finally:
     # Flush completed responses before capture; queued bytes are not sent bytes.
     # Failed/canceled writes already observed peer reset: do not count the
     # megabytes merely accepted by send() and discarded from the socket queue.
     if 'terminated' not in row:
      try:self.connection.shutdown(socket.SHUT_WR)
      except OSError:pass
      end=time.monotonic()+1
      while time.monotonic()<end:
       ti=self.connection.getsockopt(socket.IPPROTO_TCP,socket.TCP_INFO,256)
       if struct.unpack_from('=I',ti,144)[0]==0:break
       time.sleep(.001)
     # Capture before close destroys per-socket TCP accounting.
     info=self.connection.getsockopt(socket.IPPROTO_TCP,socket.TCP_INFO,256)
     if len(info)<216:raise RuntimeError('Linux TCP_INFO bytes_sent unavailable')
     tcp_sent,tcp_retrans=struct.unpack_from('=QQ',info,200)
     row.update(tcp_notsent=struct.unpack_from('=I',info,144)[0],body_send_accepted=sent,tcp_body_sent=max(0,tcp_sent-tcp_retrans-headers),tcp_payload_sent=tcp_sent,tcp_retrans=tcp_retrans,header_bytes=headers,elapsed_ms=(time.perf_counter()-t)*1000)
     conn.close();self.close_connection=True
     with trace.lock:trace.requests.append(row);trace.inflight-=1
  s=stack.enter_context(ThreadingHTTPServer(('127.0.0.1',0),Proxy));threading.Thread(target=s.serve_forever,daemon=True).start();stack.callback(s.shutdown);self.endpoint=f'http://127.0.0.1:{s.server_port}'
 def mark(self):
  self.since(0)
  with self.lock:return len(self.requests)
 def since(self,n):
  end=time.monotonic()+20
  while time.monotonic()<end:
   with self.lock:
    if self.inflight==0:return self.requests[n:].copy()
   time.sleep(.002)
  raise TimeoutError('trace inflight')
