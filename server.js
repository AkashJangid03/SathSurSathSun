const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const page=path.join(__dirname,fs.existsSync(path.join(__dirname,'public/index.html'))?'public/index.html':'index.html');
const KEY=process.env.YT_KEY,rooms=new Map(),cache=new Map();
const server=http.createServer(async(req,res)=>{
  const u=new URL(req.url,'http://x');
  const json=(c,d)=>{res.writeHead(c,{'content-type':'application/json'});res.end(JSON.stringify(d))};
  if(u.pathname==='/search'){
    const q=(u.searchParams.get('q')||'').slice(0,100);
    if(!KEY)return json(500,{error:'Server par YT_KEY set nahi hai'});
    if(cache.has(q))return json(200,cache.get(q));
    try{
      const r=await fetch('https://www.googleapis.com/youtube/v3/search?'+new URLSearchParams({part:'snippet',type:'video',videoCategoryId:'10',videoEmbeddable:'true',videoSyndicated:'true',maxResults:'40',regionCode:'IN',q,key:KEY}));
      const j=await r.json();
      if(!r.ok)return json(502,{error:j.error.message});
      const seen=new Set(),items=[];
      for(const i of j.items){
        const t=i.snippet.title;
        // long compilations and repeat uploads of one song are skipped
        const k=t.split(/[|(\[\-:]/)[0].toLowerCase().trim()||t;
        if(/jukebox|non.?stop|mashup|full album|top \d+|#shorts/i.test(t)||seen.has(k))continue;
        seen.add(k);items.push({v:i.id.videoId,t});
      }
      cache.set(q,items);return json(200,items);
    }catch(e){return json(502,{error:'YouTube se connect nahi hua'})}
  }
  res.writeHead(200,{'content-type':'text/html; charset=utf-8','referrer-policy':'strict-origin-when-cross-origin'});
  fs.createReadStream(page).pipe(res);
});
const wss=new WebSocketServer({server,maxPayload:30000});
wss.on('connection',(ws,req)=>{
  const code=new URL(req.url,'http://x').searchParams.get('room')||'';
  if(!/^[A-Z0-9]{6}$/.test(code))return ws.close();
  const room=rooms.get(code)||{peers:new Set(),state:null,rev:0};rooms.set(code,room);
  room.peers.add(ws);ws.alive=true;ws.on('pong',()=>ws.alive=true);
  const all=m=>room.peers.forEach(p=>p.readyState===1&&p.send(JSON.stringify(m)));
  ws.send(JSON.stringify({type:'state',state:room.state,now:Date.now()}));
  all({type:'count',n:room.peers.size});
  ws.on('message',raw=>{
    let d;try{d=JSON.parse(raw)}catch{return}
    if(!d||!Array.isArray(d.list)||!Number.isFinite(d.pos)||!Number.isInteger(d.i))return;
    // both phones report "song ended"; only the first one moves the queue
    if(d.auto&&d.rev!==room.rev)return;
    const list=d.list.slice(0,50).filter(s=>s&&/^[\w-]{11}$/.test(s.v)).map(s=>({v:s.v,t:String(s.t).slice(0,150)}));
    if(!list[d.i])return;
    const now=Date.now();
    room.state={list,i:d.i,playing:!!d.playing,pos:d.pos,at:now+(d.playing?2000:0),rev:++room.rev};
    all({type:'state',state:room.state,now});
  });
  ws.on('close',()=>{room.peers.delete(ws);all({type:'count',n:room.peers.size});
    if(!room.peers.size)setTimeout(()=>{if(!room.peers.size)rooms.delete(code)},3600000)});
});
setInterval(()=>wss.clients.forEach(w=>{if(!w.alive)return w.terminate();w.alive=false;w.ping()}),25000);
server.listen(process.env.PORT||3000,()=>console.log('running'));
