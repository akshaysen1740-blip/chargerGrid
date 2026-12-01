// The charging stations in our network. In a real system these live only in the DB;
// we keep a shared list so the simulator can boot without touching the database
// (physical chargers never talk to your database directly).
export const STATIONS = [
  { id: 'PUN-01', city: 'pune', powerKw: 7.4, ratePerKwh: 18 },
  { id: 'PUN-02', city: 'pune', powerKw: 22, ratePerKwh: 21 },
  { id: 'MUM-01', city: 'mumbai', powerKw: 60, ratePerKwh: 24 },
  { id: 'BLR-01', city: 'bengaluru', powerKw: 50, ratePerKwh: 22 },
];

export const findStation = (id) => STATIONS.find((s) => s.id === id);
