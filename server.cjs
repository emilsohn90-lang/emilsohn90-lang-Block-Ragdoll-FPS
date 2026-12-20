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
function list(r){broadcast(r,{t:'list',players:[...r.members.values()].map(c=>[c.id,c.name,c.car,c.seat,c.team])})}
const vector=v=>Array.isArray(v)&&v.length===3&&v.every(x=>Number.isFinite(x)&&Math.abs(x)<2000)
const KILLS_TO_WIN = 15
function matchState(r) {
 return {t:'match', mode:r.mode, kills:r.kills, wins:r.wins, winner:r.winner, round:r.round}
}
function endRound(r,team) {
 r.winner=team
 r.wins[team]++
 setTimeout(()=>{
  if(rooms.get(r.code)!==r)return
  r.kills=[0,0]
  r.round++
  r.winner=null
  for(const player of r.members.values()){player.hp=100;player.respawnAt=0}
  broadcast(r,matchState(r))
 },5000).unref()
}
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
    rooms.set(code,{code,city:!!m.city,host:c,members:new Map(),mode:m.zombies===true?"zombies":m.mode==="teams"?"teams":"sandbox",kills:[0,0],wins:[0,0],round:1,winner:null})
   }
   const r=rooms.get(code)
   if(!r||r.members.size>=8)return send(c,{t:'error',msg:r?'Rummet er fyldt':'Ukendt rumkode'})
   if(r.city!==!!m.city||(r.mode==='zombies')!==(m.zombies===true))return send(c,{t:'map',city:r.city,zombies:r.mode==='zombies',code})
   room=r;c.id=++seq;c.name=String(m.name||'').trim().slice(0,16)||'Spiller '+seq;c.car=-1;c.seat=0
   const members=[...r.members.values()]
   const red=members.filter(player=>player.team===0).length
   c.team=red<=members.length-red?0:1
   c.hp=100;c.respawnAt=0
   r.members.set(c.id,c)
   send(c,{t:'ready',id:c.id,host:r.host.id,code,url:urls[0]})
   send(c,{...matchState(r),team:c.team});list(r);return
  }
  const r=room,id=c.id,host=c===r.host
  if(m.t==='chat'&&typeof m.text==='string')broadcast(r,{t:'chat',id,text:m.text.slice(0,110)})
  if(m.t==='seat'&&r.mode!=='zombies'&&Number.isInteger(m.car)&&m.car>=-1&&m.car<(r.city?31:5)){
   const others=[...r.members.values()].filter(o=>o!==c&&o.car===m.car)
   if(m.car>=0&&(others.some(o=>o.seat===+!!m.seat)||(m.seat&&!others.length)))return send(c,{t:'busy'})
   c.car=m.car;c.seat=+!!m.seat;list(r)
  }
  if(m.t==='pose'&&vector(m.p)&&[m.y,m.a,m.w,m.hp,m.walk].every(Number.isFinite)&&Number.isInteger(m.w)&&m.w>=0&&m.w<=10&&(!m.fall||Array.isArray(m.fall)&&m.fall.length===6&&m.fall.every(a=>Array.isArray(a)&&a.length===7&&a.every(Number.isFinite)))&&raw.length<1600)broadcast(r,{...m,id},c)
  if(m.t==='down'&&r.mode==='teams'&&c.hp>0){
   c.hp=0;c.respawnAt=Date.now()+2850
  }
  if(m.t==='revive'&&r.mode==='teams'&&Date.now()>=c.respawnAt)c.hp=100
  if(m.t==='landing'&&vector(m.v))broadcast(r,{t:'landing',v:m.v},c)
  if(m.t==='hit'&&r.mode!=='zombies'&&vector(m.v)&&Number.isFinite(m.d)){
   const target=r.members.get(m.to),d=Math.max(0,Math.min(200,m.d))
   if(!target||target===c||!d)return
   if(r.mode==='teams'){
    if(r.winner!==null||c.team===target.team||c.hp<=0||target.hp<=0)return
    target.hp=Math.max(0,target.hp-d)
    send(target,{t:'hit',id,v:m.v,d,hp:target.hp})
    if(!target.hp){
     target.respawnAt=Date.now()+2850
     if(++r.kills[c.team]>=KILLS_TO_WIN)endRound(r,c.team)
     broadcast(r,matchState(r))
    }
   }else send(target,{t:'hit',id,v:m.v,d})
  }
  if(m.t==='zombieAttack'&&host&&r.mode==='zombies'&&Number.isFinite(m.d)){
   const target=r.members.get(m.to)
   if(target)send(target,{t:'zombieAttack',d:Math.max(0,Math.min(50,m.d))})
  }
  if(m.t==='zombieSplash'&&host&&r.mode==='zombies'&&Number.isSafeInteger(m.id)&&vector(m.entry)&&vector(m.exit))broadcast(r,{t:'zombieSplash',id:m.id,entry:m.entry,exit:m.exit},c)
  if(m.t==='bodyWound'&&raw.length<680&&['npc','driver','player'].includes(m.kind)&&Number.isSafeInteger(m.id)&&m.id>=0){
   const w=m.w
   if(w&&Number.isInteger(w.limb)&&w.limb>=0&&w.limb<6&&vector(w.entry)&&vector(w.exit)&&
      [...w.entry,...w.exit].every(x=>Math.abs(x)<=3)&&Number.isFinite(w.radius)&&w.radius>=.02&&w.radius<=.14&&['water','zombie','dry'].includes(w.style)){
    broadcast(r,{t:'bodyWound',kind:m.kind,id:m.id,w},c)
   }
  }
  if(m.t==='limbLoss'&&host&&['npc','driver'].includes(m.kind)&&Number.isSafeInteger(m.id)&&m.id>=0&&[1,2,3,4].includes(m.limb)&&vector(m.v))broadcast(r,{t:'limbLoss',kind:m.kind,id:m.id,limb:m.limb,v:m.v},c)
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
