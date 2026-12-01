import React, { useState, useEffect, useRef } from 'react';
import axios from 'axios';
import { io } from 'socket.io-client';
import { LineChart, Line, XAxis, YAxis, Tooltip, ResponsiveContainer } from 'recharts';

const API = import.meta.env.VITE_API_URL || '';

function Logo() {
  return (
    <div className="logo">
      <div className="logo-mark">
        <svg width="20" height="20" viewBox="0 0 24 24" fill="none"><path d="M12 2L2 7l10 5 10-5-10-5zM2 17l10 5 10-5M2 12l10 5 10-5" stroke="#fff" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round"/></svg>
      </div>
      <span>Zenthar <span className="neon">Pool</span></span>
    </div>
  );
}

export default function App() {
  const [tab, setTab] = useState('dashboard');
  const [stats, setStats] = useState(null);
  const [workers, setWorkers] = useState([]);
  const [locations, setLocations] = useState([]);
  const [blocks, setBlocks] = useState([]);
  const [chartData, setChartData] = useState([]);
  const [searchAddr, setSearchAddr] = useState('');
  const [workerInfo, setWorkerInfo] = useState(null);
  const [toast, setToast] = useState(null);
  const socketRef = useRef(null);

  const showToast = (msg, type='success') => { setToast({msg,type}); setTimeout(()=>setToast(null),4000); };

  useEffect(() => {
    const s = io(API, { transports: ['websocket','polling'] });
    socketRef.current = s;
    s.on('stats', (d) => {
      setStats(d);
      setChartData(prev => {
        const next = [...prev, { t: new Date().toLocaleTimeString(), hashrate: d.poolHashrate }];
        return next.slice(-30);
      });
    });
    s.on('workers', (d) => setWorkers(d));
    s.on('block', (b) => {
      showToast(`Block found by ${b.address.slice(0,10)}... height ${b.height}`, 'success');
      loadBlocks();
    });
    // initial
    loadAll();
    const interval = setInterval(loadAll, 8000);
    return () => { s.disconnect(); clearInterval(interval); };
  }, []);

  async function loadAll() {
    try {
      const [st, w, loc, bl] = await Promise.all([
        axios.get(`${API}/api/stats`),
        axios.get(`${API}/api/workers`),
        axios.get(`${API}/api/locations`),
        axios.get(`${API}/api/blocks`)
      ]);
      setStats(st.data);
      setWorkers(w.data);
      setLocations(loc.data);
      setBlocks(bl.data);
    } catch (e) {}
  }

  async function loadBlocks() {
    try { const r = await axios.get(`${API}/api/blocks`); setBlocks(r.data); } catch(e){}
  }

  async function searchWorker(e) {
    e && e.preventDefault();
    if (!searchAddr) return;
    try {
      const r = await axios.get(`${API}/api/worker/${searchAddr}`);
      setWorkerInfo(r.data);
    } catch (e) { showToast('Lookup failed', 'error'); }
  }

  const fmt = (n) => {
    if (n >= 1e9) return (n/1e9).toFixed(2) + ' GH/s';
    if (n >= 1e6) return (n/1e6).toFixed(2) + ' MH/s';
    if (n >= 1e3) return (n/1e3).toFixed(2) + ' KH/s';
    return n + ' H/s';
  };

  return (
    <div className="container">
      <div className="bg-grid" />
      <div className="nav">
        <Logo />
        <div className="nav-links">
          {['dashboard','workers','locations','tracker','connect'].map(t => (
            <button key={t} className={tab===t?'active':''} onClick={()=>setTab(t)}>{t.charAt(0).toUpperCase()+t.slice(1)}</button>
          ))}
        </div>
      </div>

      {tab === 'dashboard' && (
        <>
          <div className="glass card" style={{ marginBottom: 16 }}>
            <div style={{ display:'flex', alignItems:'center', gap:8, marginBottom:12 }}>
              <span className="live-dot pulse" /> <span className="muted" style={{fontSize:12,textTransform:'uppercase',letterSpacing:.6}}>Live Pool Stats</span>
            </div>
            <div className="grid2">
              <div className="stat"><div className="val neon">{fmt(stats?.poolHashrate||0)}</div><div className="lbl">Pool Hashrate</div></div>
              <div className="stat"><div className="val">{fmt(stats?.networkHashrate||0)}</div><div className="lbl">Network Hashrate</div></div>
              <div className="stat"><div className="val">{stats?.activeMiners||0}</div><div className="lbl">Active Miners</div></div>
              <div className="stat"><div className="val">{stats?.activeWorkers||0}</div><div className="lbl">Active Workers</div></div>
              <div className="stat"><div className="val">{stats?.currentDifficulty||0}</div><div className="lbl">Current Difficulty</div></div>
              <div className="stat"><div className="val">{stats?.height||0}</div><div className="lbl">Block Height</div></div>
              <div className="stat"><div className="val" style={{color:'var(--success)'}}>{stats?.acceptedShares||0}</div><div className="lbl">Accepted Shares</div></div>
              <div className="stat"><div className="val" style={{color:'var(--danger)'}}>{stats?.rejectedShares||0}</div><div className="lbl">Rejected Shares</div></div>
              <div className="stat"><div className="val" style={{color:'var(--accent)'}}>{stats?.blocksFound||0}</div><div className="lbl">Blocks Found</div></div>
            </div>
          </div>

          <div className="glass card" style={{ marginBottom:16 }}>
            <h3 style={{marginBottom:12}}>Pool Hashrate (live)</h3>
            <ResponsiveContainer width="100%" height={200}>
              <LineChart data={chartData}>
                <XAxis dataKey="t" hide />
                <YAxis tick={{fill:'#8a94b8',fontSize:10}} />
                <Tooltip contentStyle={{background:'#0f1525',border:'1px solid rgba(120,160,255,0.18)',borderRadius:8}} />
                <Line type="monotone" dataKey="hashrate" stroke="#00e5ff" strokeWidth={2} dot={false} />
              </LineChart>
            </ResponsiveContainer>
          </div>

          <div className="glass card">
            <h3 style={{marginBottom:12}}>Recent Blocks</h3>
            {blocks.length === 0 ? <p className="muted">No blocks found yet.</p> : (
              <table className="table">
                <thead><tr><th>Height</th><th>Hash</th><th>Miner</th><th>Worker</th><th>Time</th></tr></thead>
                <tbody>
                  {blocks.slice(0,10).map((b,i)=>(
                    <tr key={i}>
                      <td>{b.height}</td>
                      <td className="mono">{b.hash.slice(0,12)}...</td>
                      <td className="mono">{b.address.slice(0,12)}...</td>
                      <td>{b.worker_name}</td>
                      <td>{new Date(b.ts).toLocaleTimeString()}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        </>
      )}

      {tab === 'workers' && (
        <div className="glass card">
          <h2 style={{marginBottom:16}}>Active Workers</h2>
          {workers.length === 0 ? <p className="muted">No workers online. Start your miner!</p> : (
            <table className="table">
              <thead><tr><th>Worker</th><th>Address</th><th>Location</th><th>Hashrate</th><th>Status</th></tr></thead>
              <tbody>
                {workers.map((w,i)=>(
                  <tr key={i}>
                    <td>{w.worker}</td>
                    <td className="mono">{w.address.slice(0,12)}...</td>
                    <td>{w.location}</td>
                    <td>{fmt(w.hashrate)}</td>
                    <td><span className="live-dot" />{w.status}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      )}

      {tab === 'locations' && (
        <div className="glass card">
          <h2 style={{marginBottom:16}}>Miner Locations</h2>
          {locations.length === 0 ? <p className="muted">No active locations.</p> : (
            <div className="grid2">
              {locations.map((l,i)=>(
                <div key={i} className="glass card" style={{padding:14}}>
                  <div style={{fontWeight:600}}>{l.location}</div>
                  <div className="muted" style={{fontSize:12,marginTop:4}}>{l.miners} miner(s)</div>
                  <div className="neon" style={{marginTop:6,fontWeight:700}}>{fmt(l.hashrate)}</div>
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {tab === 'tracker' && (
        <div className="glass card" style={{maxWidth:720}}>
          <h2 style={{marginBottom:16}}>Wallet Address Tracker</h2>
          <form onSubmit={searchWorker} className="stack" style={{marginBottom:20}}>
            <div>
              <label className="label">Enter ZTH wallet address</label>
              <input className="input mono" value={searchAddr} onChange={e=>setSearchAddr(e.target.value)} placeholder="ZTH..." />
            </div>
            <button className="btn" type="submit">Track</button>
          </form>
          {workerInfo && (
            <>
              <div className="row" style={{marginBottom:16}}>
                <div className="col glass card" style={{padding:14}}>
                  <div className="muted" style={{fontSize:11,textTransform:'uppercase'}}>Live Hashrate</div>
                  <div className="neon" style={{fontSize:22,fontWeight:700}}>{fmt(workerInfo.liveHashrate)}</div>
                </div>
                <div className="col glass card" style={{padding:14}}>
                  <div className="muted" style={{fontSize:11,textTransform:'uppercase'}}>Total Shares</div>
                  <div style={{fontSize:22,fontWeight:700}}>{workerInfo.totalShares}</div>
                </div>
                <div className="col glass card" style={{padding:14}}>
                  <div className="muted" style={{fontSize:11,textTransform:'uppercase'}}>Blocks Found</div>
                  <div style={{fontSize:22,fontWeight:700,color:'var(--accent)'}}>{workerInfo.blocksFound}</div>
                </div>
                <div className="col glass card" style={{padding:14}}>
                  <div className="muted" style={{fontSize:11,textTransform:'uppercase'}}>Pending Reward</div>
                  <div style={{fontSize:22,fontWeight:700,color:'var(--success)'}}>{workerInfo.pendingReward} ZTH</div>
                </div>
              </div>
              <h3 style={{marginBottom:10}}>Workers</h3>
              {workerInfo.workers.length === 0 ? <p className="muted">No workers recorded for this address.</p> : (
                <table className="table">
                  <thead><tr><th>Worker</th><th>Location</th><th>Hashrate</th><th>Status</th><th>Last Seen</th></tr></thead>
                  <tbody>
                    {workerInfo.workers.map((w,i)=>(
                      <tr key={i}>
                        <td>{w.worker}</td>
                        <td>{w.location}</td>
                        <td>{fmt(w.hashrate)}</td>
                        <td><span className={w.status==='online'?'live-dot':''} />{w.status}</td>
                        <td>{new Date(w.lastSeen).toLocaleTimeString()}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
            </>
          )}
        </div>
      )}

      {tab === 'connect' && (
        <div className="glass card" style={{maxWidth:720}}>
          <h2 style={{marginBottom:16}}>Connect Your Miner</h2>
          <div className="stack">
            <div>
              <label className="label">Stratum Pool Address</label>
              <div className="addr mono">stratum+tcp://YOUR_SERVER_IP:{3333}</div>
            </div>
            <div>
              <label className="label">Username</label>
              <div className="addr mono">YOUR_ZTH_WALLET_ADDRESS</div>
            </div>
            <div>
              <label className="label">Password</label>
              <div className="addr mono">x</div>
            </div>
            <div>
              <label className="label">Algorithm</label>
              <div className="addr mono">Zenthar PoW (SHA-256)</div>
            </div>
            <div style={{marginTop:8}}>
              <p className="muted" style={{fontSize:13}}>Download zenthar-miner and configure config.json with the pool address above, your ZTH wallet address, and a worker name. Then run the miner and monitor live here.</p>
            </div>
          </div>
        </div>
      )}

      {toast && <div className={`toast ${toast.type}`} onClick={()=>setToast(null)}>{toast.msg}</div>}
    </div>
  );
}