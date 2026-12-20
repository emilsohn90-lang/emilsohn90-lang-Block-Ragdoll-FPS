const http=require('node:http'), fs=require('node:fs'),path=require('node:path'),zlib=require('node:zlib')
const {WebSocketServer}=require('ws'),{randomInt}=require('node:crypto')
const port=Number(process.env.PORT||8787),rooms=new Map(),urls=[]

const game=fs.readFileSync(path.join(__dirname,'game.html.gz'))
const etag='"'+require('node:crypto').createHash('sha256').update(game).digest('hex')+'"'
const server=http.createServer((req,res)=>{
 const route=req.url.split('?')[0]
 if(route==='/healthz')return res.end('ok')
 if(route==='/favicon.ico'){res.writeHead(204);return res.end()}
 if(route!=='/'||!['GET','HEAD'].includes(req.method)){res.writeHead(404);return res.end()}
 res.setHeader('Cache-Control','private, no-cache')
 res.setHeader('ETag',etag)
 res.setHeader('Vary','Accept-Encoding')
 res.setHeader('Referrer-Policy','no-referrer')
 if(req.headers['if-none-match']===etag){res.writeHead(304);return res.end()}
 res.setHeader('Content-Type','text/html; charset=utf-8')
 if((req.headers['accept-encoding']||'').includes('gzip')){
  res.setHeader('Content-Encoding','gzip')
  res.setHeader('Content-Length',game.length)
  return res.end(game)
 }
 if(req.method==='HEAD')return res.end()
 require('node:stream').Readable.from([game]).pipe(zlib.createGunzip()).pipe(res)
})
const ws=new WebSocketServer({server,path:'/room',maxPayload:100000,perMessageDeflate:{threshold:1024,concurrencyLimit:4}})
function send(c,msg){if(c.readyState===1&&c.bufferedAmount<300000)c.send(JSON.stringify(msg))}
function broadcast(r,m,skip){for(const c of r.members.values())if(c!==skip)send(c,m)}
function list(r){broadcast(r,{t:'list',players:[...r.members.values()].map(c=>[c.id,c.name,c.car,c.seat])})}
const vector=v=>Array.isArray(v)&&v.length===3&&v.every(x=>Number.isFinite(x)&&Math.abs(x)<2000)
let seq=0
ws.on('connection',(c,req)=>{
 if(req.headers.origin&& !['http://','https://'].some(s=>s+req.headers.host===req.headers.origin))return c.close()
 c.alive=true;c.on('pong',()=>c.alive=true);c.on('error',()=>c.terminate())
 let room,rate=0,last=Date.now()
 c.on('message',raw=>{
  if(Date.now()-last>=1000){rate=0;last=Date.now()}
  if(++rate>110)return c.close()
  let m;try{m=JSON.parse(raw)}catch{return}
  if(!m||typeof m.t!=='string')return
  if(!room){
   if(m.t!=='join')return
   let code=String(m.code||'').toUpperCase()
   if(!code){
    do{code=Array.from({length:6},()=> 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'[randomInt(32)]).join('')}while(rooms.has(code))
    rooms.set(code,{code,city:!!m.city,host:c,members:new Map()})
   }
   const r=rooms.get(code)
   if(!r||r.members.size>=8)return send(c,{t:'error',msg:r?'Rummet er fyldt':'Ukendt rumkode'})
   if(r.city!==!!m.city)return send(c,{t:'map',city:r.city,code})
   room=r;c.id=++seq;c.name=String(m.name||'').trim().slice(0,16)||'Spiller '+seq;c.car=-1;c.seat=0
   r.members.set(c.id,c)
   send(c,{t:'ready',id:c.id,host:r.host.id,code,url:urls[0]})
   list(r);return
  }
  const r=room,id=c.id,host=c===r.host
  if(m.t==='chat'&&typeof m.text==='string')broadcast(r,{t:'chat',id,text:m.text.slice(0,110)})
  if(m.t==='seat'&&Number.isInteger(m.car)&&m.car>=-1&&m.car<(r.city?31:5)){
   const others=[...r.members.values()].filter(o=>o!==c&&o.car===m.car)
   if(m.car>=0&&(others.some(o=>o.seat===+!!m.seat)||(m.seat&&!others.length)))return send(c,{t:'busy'})
   c.car=m.car;c.seat=+!!m.seat;list(r)
  }
  if(m.t==='pose'&&vector(m.p)&&[m.y,m.a,m.w,m.hp,m.walk].every(Number.isFinite)&&Number.isInteger(m.w)&&m.w>=0&&m.w<=10&&(!m.fall||Array.isArray(m.fall)&&m.fall.length===6&&m.fall.every(a=>Array.isArray(a)&&a.length===7&&a.every(Number.isFinite)))&&raw.length<1600)broadcast(r,{...m,id},c)
  if(m.t==='hit'&&vector(m.v)&&Number.isFinite(m.d))send(r.members.get(m.to)||{}, {t:'hit',id,v:m.v,d:Math.max(0,Math.min(200,m.d))})
  if(m.t==='world'&&host)broadcast(r,m,c)
  if(m.t==='event'&&raw.length<600&&vector(m.v)&&Number.isInteger(m.i)&&Number.isFinite(m.d))send(r.host,{...m,id})
  if(m.t==='point'&&host&&r.members.has(m.to))send(r.members.get(m.to),{t:'point'})
  if(m.t==='blast'&&host&&vector(m.v))broadcast(r,m,c)
 })
 c.on('close',()=>{
  if(!room)return
  room.members.delete(c.id)
  if(room.host===c){rooms.delete(room.code);for(const other of room.members.values())other.close(1000,'end')}
  else list(room)
 })
})
setInterval(()=>{for(const c of ws.clients){if(!c.alive)c.terminate();else{c.alive=false;c.ping()}}},25000).unref()
server.listen(port,'0.0.0.0',()=>console.log('Block Ragdoll FPS',port))
