const http=require('http'),fs=require('fs'),path=require('path'),{Server}=require('socket.io');
const page=path.join(__dirname,'index.html'),rooms=new Map(),MAX=12;
const COLORS=[0x00bcd4,0xff9800,0x8bc34a,0xe91e63,0x9c27b0,0xffeb3b,0x2196f3,0xf44336,0x009688,0x795548,0xffffff,0x607d8b];
const server=http.createServer((q,r)=>{const u=q.url.split('?')[0];
 if(u!='/'&&u!='/index.html'){r.writeHead(404);return r.end()}
 r.writeHead(200,{'content-type':'text/html; charset=utf-8','cache-control':'no-cache'});fs.createReadStream(page).pipe(r)});
const io=new Server(server,{maxHttpBufferSize:2048,pingInterval:5000,pingTimeout:10000});
const clean=(v,n)=>typeof v=='string'?v.replace(/[<>&"'\u0000-\u001f]/g,'').trim().slice(0,n):'';
const num=(v,m)=>Number.isFinite(v)?Math.max(-m,Math.min(m,v)):0;
const int=(v,max)=>Number.isInteger(v)&&v>=0&&v<max?v:null;
const notice=(code,text)=>io.to(code).emit('chat',{sys:1,text});
const newCode=()=>{let c;do c=Math.random().toString(36).slice(2,8).toUpperCase().padEnd(6,'X');while(rooms.has(c));return c};
function leave(s){const d=s.data,room=rooms.get(d.code);if(!room)return;room.delete(s);s.leave(d.code);notice(d.code,d.name+'님이 나갔어요');if(!room.size)rooms.delete(d.code);d.code=null}
let nextId=1,missionNo=0;
io.on('connection',s=>{const d=s.data;d.id=nextId++;d.count=0;d.lastChat=0;
 s.use((packet,next)=>{if(++d.count<=60)next()});
 s.on('disconnect',()=>leave(s));
 s.on('ping',m=>s.emit('pong_',m));
 s.on('join',m=>{m=m||{};leave(s);const code=m.create?newCode():clean(m.code,8).toUpperCase().replace(/[^A-Z0-9]/g,'')||'PUBLIC';
  const room=rooms.get(code)||new Set();if(room.size>=MAX)return s.emit('full');
  const used=new Set([...room].map(o=>o.data.color));d.color=COLORS.find(c=>!used.has(c));
  rooms.set(code,room);room.add(s);s.join(code);d.code=code;d.name=clean(m.name,10)||'손님'+d.id;d.state=null;
  s.emit('joined',{code,id:d.id,color:d.color});if(room.mission)s.emit('mission',room.mission);notice(code,d.name+'님이 들어왔어요')});
 s.on('state',m=>{if(!d.code||!m||!m.s)return;const p=m.s;d.name=clean(p.n,10)||d.name;
  d.state={id:d.id,k:d.color,n:d.name,x:num(p.x,5000),y:num(p.y,2000),z:num(p.z,5000),h:num(p.h,1e5),f:p.f?1:0,g:p.g?1:0,
   r:int(p.r,1e9),t:int(p.t,200)??0,j:int(p.j,50),c:Number.isInteger(p.c)||/^#[0-9a-f]{6}$/i.test(p.c)?p.c:null}});
 // 협동 미션: 방의 진행 상태는 서버가 관리
 s.on('mstart',m=>{const room=rooms.get(d.code),i=int(m&&m.i,50);if(!room||i===null)return;room.mission={n:++missionNo,i,step:0};io.to(d.code).emit('mission',room.mission);notice(d.code,d.name+'님이 협동 미션을 시작했어요')});
 s.on('mstep',m=>{const x=rooms.get(d.code)?.mission;if(x&&m&&m.n===x.n&&m.step===x.step+1){x.step=m.step;io.to(d.code).emit('mission',x)}});
 s.on('mdone',m=>{const room=rooms.get(d.code),x=room?.mission;if(x&&m&&m.n===x.n){room.mission=null;s.to(d.code).emit('mwin',x)}});
 s.on('chat',m=>{const text=clean(m&&m.text,80),now=Date.now();if(d.code&&text&&now-d.lastChat>600){d.lastChat=now;io.to(d.code).emit('chat',{from:d.name,text})}});
});
setInterval(()=>rooms.forEach((room,code)=>io.to(code).volatile.emit('world',[...room].map(s=>s.data.state).filter(Boolean))),50);
setInterval(()=>io.sockets.sockets.forEach(s=>s.data.count=0),1000);
server.listen(process.env.PORT||3000,'0.0.0.0',()=>console.log('드리프트 시티 서버: http://localhost:'+(process.env.PORT||3000)));
