import type { HeatmapResponse } from '../../types/pulse';
import { formatCompactUsd } from '../../utils/indicators';

export interface GexMatrixTableProps {
  heatmap: HeatmapResponse | null;
  loading?: boolean;
}

export function GexMatrixTable({ heatmap, loading }: GexMatrixTableProps) {
  if (loading) {
    return <div className="gex-empty">加载热力图矩阵中...</div>;
  }
  if (!heatmap || !heatmap.available || !heatmap.rows.length) {
    return (
      <div className="gex-empty" data-testid="gex-matrix-empty">
        {heatmap?.error ?? '当前标的/日期暂无本地热力图缓存（缺失 ≠ 0）'}
      </div>
    );
  }

  // STRICT: only highlight closest strike when spot_usd is explicitly finite (never default to 0).
  const hasSpot = typeof heatmap.spot_usd === 'number' && Number.isFinite(heatmap.spot_usd);
  let closestStrike: number | null = null;
  if (hasSpot) {
    const spot = heatmap.spot_usd as number;
    let bestDist = Infinity;
    for (const row of heatmap.rows) {
      const d = Math.abs(row.strike - spot);
      if (d < bestDist) {
        bestDist = d;
        closestStrike = row.strike;
      }
    }
  }

  return (
    <div className="gex-matrix-wrap" data-testid="gex-matrix-table">
      <table className="gex-hm-table">
        <thead>
          <tr>
            <th>Strike</th>
            {heatmap.expirations.map((exp) => (
              <th key={exp}>{exp.slice(5)}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {heatmap.rows.map((row) => {
            const isSpot = closestStrike !== null && row.strike === closestStrike;
            return (
              <tr key={row.strike} className={isSpot ? 'spot-row' : undefined}>
                <th>
                  {row.strike}
                  {isSpot ? ' ◀' : ''}
                </th>
                {row.cells.map((cell, ci) => {
                  // STRICT: missing cell MUST display "--", never 0.
                  if (cell.net_usd === null || cell.net_usd === undefined || !Number.isFinite(cell.net_usd)) {
                    return (
                      <td key={ci} className="missing-cell">
                        --
                      </td>
                    );
                  }
                  const alpha = 0.08 + 0.52 * Math.min(1, Math.max(0, cell.intensity ?? 0.3));
                  const bg =
                    cell.net_usd >= 0
                      ? `rgba(16,185,129,${alpha.toFixed(2)})`
                      : `rgba(239,68,68,${alpha.toFixed(2)})`;
                  return (
                    <td key={ci} style={{ background: bg, color: '#f8fafc' }}>
                      {cell.is_king ? '👑' : ''}
                      {formatCompactUsd(cell.net_usd)}
                    </td>
                  );
                })}
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
