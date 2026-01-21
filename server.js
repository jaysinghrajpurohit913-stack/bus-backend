// Local Bus Route Intelligence - Backend API
// Deploy on: Railway.app or Render.com (free tier)

const express = require('express');
const cors = require('cors');
const { createClient } = require('@supabase/supabase-js');

const app = express();
app.use(cors());
app.use(express.json());

// Supabase setup (free tier: supabase.com)
const supabase = createClient(
  process.env.SUPABASE_URL || 'YOUR_SUPABASE_URL',
  process.env.SUPABASE_KEY || 'YOUR_SUPABASE_KEY'
);

// ==========================================
// 1️⃣ INGESTION LAYER - Receive Stop Events
// ==========================================

app.post('/api/v1/events/stop', async (req, res) => {
  try {
    const { device_id, route_id, timestamp, lat, lng, confidence } = req.body;

    // Basic validation
    if (!device_id || !route_id || !lat || !lng) {
      return res.status(400).json({ error: 'Missing required fields' });
    }

    // Sanity checks
    if (lat < -90 || lat > 90 || lng < -180 || lng > 180) {
      return res.status(400).json({ error: 'Invalid coordinates' });
    }

    // Check device authorization
    const { data: device } = await supabase
      .from('devices')
      .select('*')
      .eq('device_id', device_id)
      .eq('is_active', true)
      .single();

    if (!device) {
      return res.status(403).json({ error: 'Device not authorized' });
    }

    // Store raw event
    const { data, error } = await supabase
      .from('raw_events')
      .insert({
        device_id,
        route_id,
        timestamp: timestamp || new Date().toISOString(),
        lat,
        lng,
        confidence: confidence || 0.8,
        processed: false
      });

    if (error) throw error;

    res.json({ success: true, message: 'Event received' });

  } catch (err) {
    console.error('Event ingestion error:', err);
    res.status(500).json({ error: 'Server error' });
  }
});

// ==========================================
// 2️⃣ BATCH PROCESSING - Clean & Cluster
// ==========================================

app.post('/api/v1/admin/process-events', async (req, res) => {
  try {
    // Get unprocessed events
    const { data: events } = await supabase
      .from('raw_events')
      .select('*')
      .eq('processed', false)
      .order('timestamp', { ascending: true });

    if (!events || events.length === 0) {
      return res.json({ message: 'No events to process' });
    }

    // Group by route
    const byRoute = {};
    events.forEach(e => {
      if (!byRoute[e.route_id]) byRoute[e.route_id] = [];
      byRoute[e.route_id].push(e);
    });

    let clustered = 0;

    for (const [routeId, routeEvents] of Object.entries(byRoute)) {
      // Simple clustering: group events within 100m
      const clusters = clusterStops(routeEvents, 100);

      for (const cluster of clusters) {
        // Calculate centroid
        const centroid = calculateCentroid(cluster);

        // Find or create stop
        const { data: existingStop } = await supabase
          .from('stops')
          .select('*')
          .eq('route_id', routeId)
          .gte('lat', centroid.lat - 0.001)
          .lte('lat', centroid.lat + 0.001)
          .gte('lng', centroid.lng - 0.001)
          .lte('lng', centroid.lng + 0.001)
          .single();

        let stopId;
        if (existingStop) {
          stopId = existingStop.id;
        } else {
          const { data: newStop } = await supabase
            .from('stops')
            .insert({
              route_id: routeId,
              lat: centroid.lat,
              lng: centroid.lng,
              name: `Stop ${Date.now()}`,
              confidence: cluster.length / routeEvents.length
            })
            .select()
            .single();
          stopId = newStop.id;
        }

        // Record arrival times
        for (const event of cluster) {
          await supabase.from('arrivals').insert({
            stop_id: stopId,
            route_id: routeId,
            arrival_time: event.timestamp,
            device_id: event.device_id
          });
        }

        clustered++;
      }
    }

    // Mark events as processed
    await supabase
      .from('raw_events')
      .update({ processed: true })
      .in('id', events.map(e => e.id));

    res.json({ 
      success: true, 
      processed: events.length,
      clusters: clustered
    });

  } catch (err) {
    console.error('Processing error:', err);
    res.status(500).json({ error: 'Processing failed' });
  }
});

// ==========================================
// 3️⃣ USER API - Get Predictions
// ==========================================

app.get('/api/v1/routes', async (req, res) => {
  try {
    const { data: routes } = await supabase
      .from('routes')
      .select('id, name, city, is_active')
      .eq('is_active', true);

    res.json({ routes: routes || [] });
  } catch (err) {
    res.status(500).json({ error: 'Failed to fetch routes' });
  }
});

app.get('/api/v1/routes/:routeId/stops', async (req, res) => {
  try {
    const { routeId } = req.params;

    const { data: stops } = await supabase
      .from('stops')
      .select('id, name, lat, lng, sequence')
      .eq('route_id', routeId)
      .order('sequence', { ascending: true });

    res.json({ stops: stops || [] });
  } catch (err) {
    res.status(500).json({ error: 'Failed to fetch stops' });
  }
});

app.get('/api/v1/predictions/:stopId', async (req, res) => {
  try {
    const { stopId } = req.params;

    // Get stop info
    const { data: stop } = await supabase
      .from('stops')
      .select('*, routes(name)')
      .eq('id', stopId)
      .single();

    if (!stop) {
      return res.status(404).json({ error: 'Stop not found' });
    }

    // Get recent arrivals (last 7 days)
    const sevenDaysAgo = new Date();
    sevenDaysAgo.setDate(sevenDaysAgo.getDate() - 7);

    const { data: arrivals } = await supabase
      .from('arrivals')
      .select('arrival_time')
      .eq('stop_id', stopId)
      .gte('arrival_time', sevenDaysAgo.toISOString())
      .order('arrival_time', { ascending: false });

    if (!arrivals || arrivals.length < 3) {
      return res.json({
        stop_name: stop.name,
        route_name: stop.routes.name,
        prediction: null,
        message: 'Not enough data yet',
        reliability: 'low'
      });
    }

    // Calculate arrival window for current hour
    const now = new Date();
    const currentHour = now.getHours();

    const relevantArrivals = arrivals
      .map(a => new Date(a.arrival_time))
      .filter(d => d.getHours() === currentHour);

    if (relevantArrivals.length === 0) {
      return res.json({
        stop_name: stop.name,
        route_name: stop.routes.name,
        prediction: null,
        message: 'No data for this hour',
        reliability: 'low'
      });
    }

    // Get last reported stop
    const { data: lastEvent } = await supabase
      .from('arrivals')
      .select('*, stops(name)')
      .eq('route_id', stop.route_id)
      .order('arrival_time', { ascending: false })
      .limit(1)
      .single();

    // Calculate prediction window
    const minutes = relevantArrivals.map(d => d.getMinutes());
    const minMinute = Math.min(...minutes);
    const maxMinute = Math.max(...minutes);

    const prediction = {
      stop_name: stop.name,
      route_name: stop.routes.name,
      expected_window: {
        start: `${String(currentHour).padStart(2, '0')}:${String(minMinute).padStart(2, '0')}`,
        end: `${String(currentHour).padStart(2, '0')}:${String(maxMinute).padStart(2, '0')}`
      },
      last_reported: lastEvent ? {
        stop: lastEvent.stops.name,
        time: new Date(lastEvent.arrival_time).toLocaleTimeString()
      } : null,
      reliability: relevantArrivals.length > 10 ? 'high' : 
                   relevantArrivals.length > 5 ? 'medium' : 'low',
      data_freshness: new Date().toISOString()
    };

    res.json(prediction);

  } catch (err) {
    console.error('Prediction error:', err);
    res.status(500).json({ error: 'Failed to generate prediction' });
  }
});

// ==========================================
// 4️⃣ ADMIN API
// ==========================================

app.post('/api/v1/admin/devices', async (req, res) => {
  try {
    const { device_id, route_id, driver_name } = req.body;

    const { data, error } = await supabase
      .from('devices')
      .insert({
        device_id,
        route_id,
        driver_name,
        is_active: true,
        registered_at: new Date().toISOString()
      });

    if (error) throw error;

    res.json({ success: true, message: 'Device registered' });
  } catch (err) {
    res.status(500).json({ error: 'Registration failed' });
  }
});

// ==========================================
// HELPER FUNCTIONS
// ==========================================

function clusterStops(events, thresholdMeters) {
  const clusters = [];
  const used = new Set();

  for (let i = 0; i < events.length; i++) {
    if (used.has(i)) continue;

    const cluster = [events[i]];
    used.add(i);

    for (let j = i + 1; j < events.length; j++) {
      if (used.has(j)) continue;

      const dist = haversineDistance(
        events[i].lat, events[i].lng,
        events[j].lat, events[j].lng
      );

      if (dist <= thresholdMeters) {
        cluster.push(events[j]);
        used.add(j);
      }
    }

    clusters.push(cluster);
  }

  return clusters;
}

function calculateCentroid(cluster) {
  const lat = cluster.reduce((sum, e) => sum + e.lat, 0) / cluster.length;
  const lng = cluster.reduce((sum, e) => sum + e.lng, 0) / cluster.length;
  return { lat, lng };
}

function haversineDistance(lat1, lng1, lat2, lng2) {
  const R = 6371000; // Earth radius in meters
  const dLat = (lat2 - lat1) * Math.PI / 180;
  const dLng = (lng2 - lng1) * Math.PI / 180;
  const a = Math.sin(dLat/2) * Math.sin(dLat/2) +
            Math.cos(lat1 * Math.PI / 180) * Math.cos(lat2 * Math.PI / 180) *
            Math.sin(dLng/2) * Math.sin(dLng/2);
  const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1-a));
  return R * c;
}

// ==========================================
// START SERVER
// ==========================================

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`🚌 Bus Intelligence API running on port ${PORT}`);
});