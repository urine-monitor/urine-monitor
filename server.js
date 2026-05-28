// ============================================================
//  URINE MONITOR  —  Backend Node.js
//  Express + MongoDB (Mongoose) + WebSocket
// ============================================================

const express   = require('express');
const mongoose  = require('mongoose');
const { WebSocketServer } = require('ws');
const cors      = require('cors');
const http      = require('http');
const path      = require('path');

const PORT       = process.env.PORT || 3000;
const MONGO_URI  = process.env.MONGODB_URI || 'mongodb://localhost:27017/urine_monitor';

// ── KONEKSI MONGODB ──────────────────────────────────────────
mongoose.connect(MONGO_URI)
  .then(() => console.log('[DB] MongoDB terhubung ✓'))
  .catch(err => console.error('[DB] Gagal koneksi:', err.message));

// ── SCHEMA & MODEL ───────────────────────────────────────────
const bedSchema = new mongoose.Schema({
  bed_id:         { type: String, required: true, unique: true },
  patient_name:   { type: String, default: '' },
  patient_age:    { type: Number, default: 0 },
  patient_gender: { type: String, default: '' },
  diagnosis:      { type: String, default: '' },
  is_active:      { type: Boolean, default: true },
  registered_at:  { type: Date, default: Date.now }
});

const sessionSchema = new mongoose.Schema({
  bed_id:      { type: String, required: true, index: true },
  berat_gram:  { type: Number, required: true },
  ntu:         { type: Number, required: true },
  r:           { type: Number, default: 0 },
  g:           { type: Number, default: 0 },
  b:           { type: Number, default: 0 },
  warna_label: { type: String, default: '' },
  warna_hex:   { type: String, default: '' },
  status:      { type: String, default: 'Normal' },
  recorded_at: { type: Date, default: Date.now, index: true }
});

const Bed     = mongoose.model('Bed', bedSchema);
const Session = mongoose.model('Session', sessionSchema);

// Seed bed awal jika belum ada
async function seedBeds() {
  const count = await Bed.countDocuments();
  if (count === 0) {
    await Bed.insertMany([
      { bed_id:'BED-1A', patient_name:'Budi Santoso',  patient_age:54, patient_gender:'L', diagnosis:'Post-op Appendix' },
      { bed_id:'BED-1B', patient_name:'Siti Rahayu',   patient_age:38, patient_gender:'P', diagnosis:'ISK' },
      { bed_id:'BED-2A', patient_name:'Ahmad Fauzi',   patient_age:67, patient_gender:'L', diagnosis:'Diabetes Mellitus' },
      { bed_id:'BED-2B', patient_name:'Dewi Lestari',  patient_age:45, patient_gender:'P', diagnosis:'Batu Ginjal' },
      { bed_id:'BED-3A', patient_name:'Rudi Hartono',  patient_age:29, patient_gender:'L', diagnosis:'Hematuria' },
      { bed_id:'BED-3B', patient_name:'', patient_age:0, patient_gender:'', diagnosis:'' },
    ]);
    console.log('[DB] Seed beds selesai');
  }
}
mongoose.connection.once('open', seedBeds);

// ── HELPER: WARNA & STATUS ───────────────────────────────────
function getWarnaInfo(ntu) {
  if (ntu <  5) return { label:'Jernih',        hex:'#D0EEFF', status:'Normal'    };
  if (ntu < 15) return { label:'Kuning Pucat',  hex:'#FFF9A0', status:'Normal'    };
  if (ntu < 25) return { label:'Kuning Normal', hex:'#FFE230', status:'Normal'    };
  if (ntu < 40) return { label:'Kuning Tua',    hex:'#F5C842', status:'Perhatian' };
  if (ntu < 60) return { label:'Oranye',        hex:'#E87B22', status:'Bahaya'    };
  return              { label:'Cokelat',        hex:'#8B5E3C', status:'Bahaya'    };
}

// ── EXPRESS + WS ─────────────────────────────────────────────
const app    = express();
const server = http.createServer(app);
const wss    = new WebSocketServer({ server });

app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

function broadcast(data) {
  const msg = JSON.stringify(data);
  wss.clients.forEach(c => { if (c.readyState === 1) c.send(msg); });
}

wss.on('connection', ws => {
  console.log('[WS] Client terhubung');
  ws.on('close', () => console.log('[WS] Client disconnect'));
});

// ── API: TERIMA DATA DARI ESP32 ──────────────────────────────
app.post('/api/data', async (req, res) => {
  try {
    const { device_id, berat_gram, ntu, r=0, g=0, b=0 } = req.body;
    if (!device_id || berat_gram == null || ntu == null)
      return res.status(400).json({ error: 'Field tidak lengkap' });

    // Auto-register bed jika belum ada
    await Bed.findOneAndUpdate(
      { bed_id: device_id },
      { $setOnInsert: { bed_id: device_id } },
      { upsert: true, new: true }
    );

    const info = getWarnaInfo(ntu);
    const session = await Session.create({
      bed_id: device_id, berat_gram, ntu, r, g, b,
      warna_label: info.label, warna_hex: info.hex, status: info.status
    });

    console.log(`[DATA] ${device_id} | ${berat_gram}g | NTU:${ntu} | ${info.label}`);
    broadcast({ type: 'new_session', session });
    res.json({ ok: true, id: session._id });
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: err.message });
  }
});

// ── API: SEMUA BED + RINGKASAN HARI INI ─────────────────────
app.get('/api/beds', async (req, res) => {
  try {
    const beds = await Bed.find().sort({ bed_id: 1 });
    const today = new Date();
    today.setHours(0,0,0,0);

    const result = await Promise.all(beds.map(async bed => {
      const sessions = await Session.find({
        bed_id: bed.bed_id,
        recorded_at: { $gte: today }
      }).sort({ recorded_at: -1 });

      const totalBerat = sessions.reduce((s,x) => s + x.berat_gram, 0);
      const avgNtu     = sessions.length ? Math.round(sessions.reduce((s,x) => s + x.ntu, 0) / sessions.length) : 0;
      const last       = sessions[0] || null;

      return {
        ...bed.toObject(),
        today: {
          total_sesi:  sessions.length,
          total_berat: Math.round(totalBerat),
          avg_ntu:     avgNtu,
          last_time:   last ? last.recorded_at : null,
        },
        last_session:   last,
        current_status: last ? last.status : 'idle',
      };
    }));

    res.json(result);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ── API: HISTORI SESI SATU BED ───────────────────────────────
app.get('/api/bed/:bed_id/sessions', async (req, res) => {
  try {
    const { bed_id } = req.params;
    const { date, limit = 100 } = req.query;

    const filter = { bed_id };
    if (date) {
      const d = new Date(date);
      const d2 = new Date(date);
      d2.setDate(d2.getDate() + 1);
      filter.recorded_at = { $gte: d, $lt: d2 };
    }

    const sessions = await Session.find(filter)
      .sort({ recorded_at: -1 })
      .limit(parseInt(limit));

    const bed = await Bed.findOne({ bed_id });
    res.json({ bed, sessions });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ── API: UPDATE DATA PASIEN ───────────────────────────────────
app.put('/api/bed/:bed_id', async (req, res) => {
  try {
    const { bed_id } = req.params;
    const { patient_name, patient_age, patient_gender, diagnosis } = req.body;
    await Bed.findOneAndUpdate(
      { bed_id },
      { patient_name, patient_age, patient_gender, diagnosis },
      { upsert: true }
    );
    broadcast({ type: 'bed_updated', bed_id });
    res.json({ ok: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ── API: KOSONGKAN BED ───────────────────────────────────────
app.delete('/api/bed/:bed_id/patient', async (req, res) => {
  try {
    await Bed.findOneAndUpdate(
      { bed_id: req.params.bed_id },
      { patient_name:'', patient_age:0, patient_gender:'', diagnosis:'' }
    );
    broadcast({ type: 'bed_updated', bed_id: req.params.bed_id });
    res.json({ ok: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ── API: STATISTIK GLOBAL HARI INI ──────────────────────────
app.get('/api/stats', async (req, res) => {
  try {
    const today = new Date(); today.setHours(0,0,0,0);
    const sessions = await Session.find({ recorded_at: { $gte: today } });
    res.json({
      total_sesi_hari_ini: sessions.length,
      bed_aktif:    [...new Set(sessions.map(s => s.bed_id))].length,
      total_bahaya:    sessions.filter(s => s.status === 'Bahaya').length,
      total_perhatian: sessions.filter(s => s.status === 'Perhatian').length,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ── FALLBACK: Semua route ke index.html ──────────────────────
app.get('*', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

// ── START ────────────────────────────────────────────────────
server.listen(PORT, () => {
  console.log(`\n🚀 Server: http://localhost:${PORT}`);
  console.log(`   MongoDB: ${MONGO_URI.replace(/:([^@]+)@/, ':***@')}\n`);
});
