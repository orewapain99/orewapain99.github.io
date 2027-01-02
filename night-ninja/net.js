// Online rooms over PeerJS. The room creator is the hub and relays every player's state.
(function(){
let pending=null;
const PREFIX='orewapain-nightninja-';
window.netCancel=()=>{pending&&pending();pending=null};
window.netJoin=(name,host,max)=>new Promise((resolve,reject)=>{
 window.netCancel();
 const id=PREFIX+name, peer=host?new Peer(id):new Peer(), others=new Map(), conns=new Map(), fns=new Set();
 let mine={}, dead=false, beat=null, ready=false;
 const emit=()=>fns.forEach(f=>f());
 const send=(c,m)=>{if(!c.open)return;const d=c.dataChannel;if(d&&d.bufferedAmount>200000&&m.fast)return;c.send(m)};
 const destroy=()=>{if(dead)return;dead=true;clearInterval(beat);clearTimeout(timer);try{peer.destroy()}catch(e){}};
 const fail=e=>{if(ready||dead)return;destroy();pending=null;reject(e)};
 const timer=setTimeout(()=>fail(new Error('timeout')),20000);
 pending=destroy;
 const room={
  presence(o){Object.assign(mine,o);const fast=!('r' in o)&&!('go' in o);conns.forEach(c=>send(c,{t:'p',id:peer.id,d:o,fast}))},
  peers(){return[{peer:peer.id,isMe:true,presence:mine},...[...others].map(([p,d])=>({peer:p,isMe:false,presence:d}))]},
  onPeers(f){fns.add(f);setTimeout(()=>{if(fns.has(f))f()},0);return()=>fns.delete(f)},
  leave:destroy};
 const done=()=>{if(ready||dead)return;ready=true;clearTimeout(timer);pending=null;resolve(room)};
 const merge=(p,d)=>{others.set(p,Object.assign(others.get(p)||{},d))};
 const gone=c=>{if(dead||conns.get(c.peer)!==c)return;conns.delete(c.peer);c.close();
  if(host){others.delete(c.peer);conns.forEach(o=>send(o,{t:'x',id:c.peer}))}else others.clear();emit()};
 const wire=c=>{
  c.seen=Date.now();
  c.on('data',m=>{c.seen=Date.now();if(!m||dead)return;
   if(m.t=='p'){const from=host?c.peer:m.id;merge(from,m.d);if(host)conns.forEach(o=>{if(o!==c)send(o,{t:'p',id:from,d:m.d,fast:m.fast})});emit()}
   else if(m.t=='x'&&!host){others.delete(m.id);emit()}});
  c.on('close',()=>gone(c));c.on('error',()=>gone(c));
 };
 const opened=c=>{conns.set(c.peer,c);send(c,{t:'p',id:peer.id,d:mine});
  if(host)others.forEach((d,p)=>send(c,{t:'p',id:p,d}))};
 peer.on('open',()=>{if(host)return done();
  const c=peer.connect(id,{reliable:true});wire(c);c.on('open',()=>{opened(c);done()});c.on('close',()=>fail(new Error('full')))});
 peer.on('connection',c=>{if(!host)return c.close();wire(c);
  c.on('open',()=>{if(conns.size>=max-1)return c.close();opened(c)})});
 peer.on('disconnected',()=>{if(!dead)setTimeout(()=>{if(!dead&&!peer.destroyed)peer.reconnect()},2000)});
 peer.on('error',e=>fail(e));
 beat=setInterval(()=>{const now=Date.now();conns.forEach(c=>{if(now-c.seen>12000)gone(c);else send(c,{t:'h'})})},2000);
});
})();
