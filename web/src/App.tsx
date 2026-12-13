import { Navigate, Route, Routes } from "react-router-dom";

import { Header } from "./components/Header";
import { Explorer } from "./pages/Explorer";
import { Journeys } from "./pages/Journeys";
import { Rankings } from "./pages/Rankings";
import { Status } from "./pages/Status";
import { MapPage } from "./pages/MapPage";
import { Pulse } from "./pages/Pulse";

export function App() {
  return (
    <>
      <Header />
      <Routes>
        <Route path="/" element={<Pulse />} />
        <Route path="/map" element={<MapPage />} />
        <Route path="/journeys" element={<Journeys />} />
        <Route path="/rankings" element={<Rankings />} />
        <Route path="/explorer" element={<Explorer />} />
        <Route path="/status" element={<Status />} />
        <Route path="*" element={<Navigate to="/" replace />} />
      </Routes>
      <footer className="footer">
        <span>RailStream is unofficial and built on open data. Not affiliated with Network Rail or any train operator.</span>
        <span>
          Train movements: Network Rail open data feeds, used under the{" "}
          <a href="https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/">Open Government Licence v3.0</a>.
          Station locations: NaPTAN (OGL v3.0). Map data © OpenStreetMap contributors.
        </span>
      </footer>
    </>
  );
}
