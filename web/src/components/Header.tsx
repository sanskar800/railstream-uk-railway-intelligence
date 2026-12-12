import { NavLink, useLocation } from "react-router-dom";

import { api } from "../api";
import { useDay } from "../day";
import { useApi } from "../useApi";

const NAV = [
  { to: "/", label: "Pulse" },
  { to: "/map", label: "Map" },
  { to: "/journeys", label: "Journeys" },
  { to: "/rankings", label: "Rankings" },
  { to: "/explorer", label: "Explorer" },
  { to: "/status", label: "Status" },
];

export function Logo() {
  return (
    <svg width="24" height="24" viewBox="0 0 24 24" aria-hidden="true">
      <rect x="1" y="1" width="22" height="22" rx="6" fill="#14171B" />
      <path d="M6.5 16.5 L12 7.5 L17.5 16.5" stroke="#F59E0B" strokeWidth="2.2" fill="none" strokeLinecap="round" strokeLinejoin="round" />
      <path d="M8.6 13.2 H15.4" stroke="#FFFFFF" strokeWidth="1.6" strokeLinecap="round" />
    </svg>
  );
}

export function Header() {
  const [day, setDay] = useDay();
  const { search } = useLocation();
  const days = useApi(() => api.days(), []);

  return (
    <header className="header">
      <div className="header-inner">
        <NavLink to={{ pathname: "/", search }} className="brand">
          <Logo />
          <span>RailStream</span>
        </NavLink>
        <nav aria-label="Main" className="nav">
          {NAV.map((item) => (
            <NavLink key={item.to} to={{ pathname: item.to, search }} end={item.to === "/"} className="nav-link">
              {item.label}
            </NavLink>
          ))}
        </nav>
        <div className="header-tools">
          <label className="day-picker">
            <span>Day</span>
            <input
              type="date"
              value={day ?? days.data?.last_day ?? ""}
              min={days.data?.first_day}
              max={days.data?.last_day}
              onChange={(e) => setDay(e.target.value || undefined)}
            />
          </label>
          {day && (
            <button type="button" className="link-button" onClick={() => setDay(undefined)}>
              Latest
            </button>
          )}
          <span className="unofficial">Unofficial · open data</span>
        </div>
      </div>
    </header>
  );
}
