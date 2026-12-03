import React from 'react';

interface Point {
  label: string;
  throughput: number;
  p95: number;
}

interface ThroughputChartProps {
  points: Point[];
}

export const ThroughputChart: React.FC<ThroughputChartProps> = ({ points }) => {
  const width = 640;
  const height = 180;
  const pad = 24;

  const maxThroughput = Math.max(
    10,
    ...points.map((p) => p.throughput)
  );

  const buildPath = (values: number[], maxVal: number): string => {
    if (values.length === 0) return '';
    return values
      .map((val, idx) => {
        const x =
          pad +
          (idx / Math.max(1, values.length - 1)) * (width - pad * 2);
        const y =
          height - pad - (val / Math.max(1, maxVal)) * (height - pad * 2);
        return `${idx === 0 ? 'M' : 'L'} ${x.toFixed(1)} ${y.toFixed(1)}`;
      })
      .join(' ');
  };

  const throughputPath = buildPath(
    points.map((p) => p.throughput),
    maxThroughput
  );

  return (
    <svg
      viewBox={`0 0 ${width} ${height}`}
      style={{ width: '100%', height: '190px', display: 'block' }}
      aria-label="Live throughput chart"
    >
      <defs>
        <linearGradient id="tpFill" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stopColor="#38bdf8" stopOpacity="0.35" />
          <stop offset="100%" stopColor="#38bdf8" stopOpacity="0.02" />
        </linearGradient>
      </defs>

      {[0.25, 0.5, 0.75, 1].map((ratio) => {
        const y = height - pad - ratio * (height - pad * 2);
        return (
          <line
            key={ratio}
            x1={pad}
            y1={y}
            x2={width - pad}
            y2={y}
            stroke="#23304f"
            strokeDasharray="4 4"
          />
        );
      })}

      {throughputPath && (
        <>
          <path
            d={`${throughputPath} L ${width - pad} ${height - pad} L ${pad} ${height - pad} Z`}
            fill="url(#tpFill)"
          />
          <path
            d={throughputPath}
            fill="none"
            stroke="#38bdf8"
            strokeWidth="2.5"
            strokeLinecap="round"
            strokeLinejoin="round"
          />
        </>
      )}

      <text x={pad} y={14} fill="#93a4c7" fontSize="11">
        Peak: {maxThroughput.toFixed(1)} jobs/s
      </text>
    </svg>
  );
};
