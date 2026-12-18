import { fmtPoints, fmtPrice, fmtTime } from "@/lib/format";

// Best available price per side for each game (mart.game_oddbest rows), decimal odds.
export default function OddsTable({ games }) {
  if (!games.length) return <p className="tagline">No games with odds today.</p>;
  return (
    <div className="table-scroll">
      <table>
        <thead>
          <tr>
            <th>Game</th>
            <th>Time</th>
            <th>Moneyline</th>
            <th>Spread</th>
            <th>Total</th>
          </tr>
        </thead>
        <tbody>
          {games.map((g) => (
            <tr key={g.game_id}>
              <td><span className="badge">{g.game_concat.split("_")[0]}</span> {g.away_abbr} @ <strong>{g.home_abbr}</strong></td>
              <td>{fmtTime(g.game_ts)}</td>
              <td>{g.away_abbr} {fmtPrice(g.ml_away_price)}<br />{g.home_abbr} {fmtPrice(g.ml_home_price)}</td>
              <td>
                {g.away_abbr} {fmtPoints(g.spr_away_points)} ({fmtPrice(g.spr_away_price)})<br />
                {g.home_abbr} {fmtPoints(g.spr_home_points)} ({fmtPrice(g.spr_home_price)})
              </td>
              <td>
                O {g.over_points ?? ""} ({fmtPrice(g.over_price)})<br />
                U {g.under_points ?? ""} ({fmtPrice(g.under_price)})
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
