import { fmtInt } from "../format.js";

// A meter's cyclometer register: one drum per digit, the last drum red as on real electricity meters.
// Each drum is keyed by its digit, so a changed digit remounts and rolls in.
export default function Register({ value, digits = 7, label }) {
  const chars = String(Math.max(0, Math.round(value ?? 0))).padStart(digits, "0").split("");
  return (
    <div className="register" role="img" aria-label={`${label}: ${fmtInt(value)}`}>
      {chars.map((c, i) => (
        <span key={`${i}-${c}`} className={i === chars.length - 1 ? "register__drum register__drum--last" : "register__drum"}>
          {c}
        </span>
      ))}
    </div>
  );
}
