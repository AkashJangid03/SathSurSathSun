const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const page=path.join(__dirname,fs.existsSync(path.join(__dirname,'public/index.html'))?'public/index.html':'index.html');
const KEY=process.env.YT_KEY,rooms=new Map(),cache=new Map();
const server=http.createServer(async(req,res)=>{
  const u=new URL(req.url,'http://x');
  const json=(code,d)=>{res.writeHead(code,{'content-type':'application/json'});res.end(JSON.stringify(d))};
  if(u.pathname==='/search'){
    const q=(u.searchParams.get('q')||'').slice(0,100);
    if(!KEY)return json(500,{error:'Server par YT_KEY set nahi hai'});
    if(cache.has(q))return json(200,cache.get(q));
    try{
      const r=await fetch('https://www.googleapis.com/youtube/v3/search?'+new URLSearchParams({part:'snippet',type:'video',videoEmbeddable:'true',videoSyndicated:'true',maxResults:'15',regionCode:'IN',q,key:KEY}));
      const j=await r.json();
      if(!r.ok)return json(502,{error:j.error.message});
      const items=j.items.map(i=>({v:i.id.videoId,t:i.snippet.title,img:i.snippet.thumbnails.default.url}));
      cache.set(q,items);return json(200,items);
    }catch(e){return json(502,{error:'YouTube se connect nahi hua'})}
  }
  res.writeHead(200,{'content-type':'text/html; charset=utf-8','referrer-policy':'strict-origin-when-cross-origin'});
  fs.createReadStream(page).pipe(res);
});
const wss=new WebSocketServer({server,maxPayload:2000});
wss.on('connection',(ws,req)=>{
  const code=new URL(req.url,'http://x').searchParams.get('room')||'';
  if(!/^[A-Z0-9]{6}$/.test(code))return ws.close();
  const room=rooms.get(code)||{peers:new Set(),state:null};rooms.set(code,room);
  room.peers.add(ws);ws.alive=true;ws.on('pong',()=>ws.alive=true);
  const all=m=>room.peers.forEach(p=>p.readyState===1&&p.send(JSON.stringify(m)));
  ws.send(JSON.stringify({type:'state',state:room.state,now:Date.now()}));
  all({type:'count',n:room.peers.size});
  ws.on('message',raw=>{
    let d;try{d=JSON.parse(raw)}catch{return}
    if(!d||!/^[\w-]{11}$/.test(d.v)||!Number.isFinite(d.pos))return;
    const now=Date.now();
    room.state={v:d.v,t:String(d.t).slice(0,200),playing:!!d.playing,pos:d.pos,at:now+(d.playing?2000:0)};
    all({type:'state',state:room.state,now});
  });
  ws.on('close',()=>{room.peers.delete(ws);all({type:'count',n:room.peers.size});
    if(!room.peers.size)setTimeout(()=>{if(!room.peers.size)rooms.delete(code)},3600000)});
});
setInterval(()=>wss.clients.forEach(w=>{if(!w.alive)return w.terminate();w.alive=false;w.ping()}),25000);
server.listen(process.env.PORT||3000,()=>console.log('running'));
