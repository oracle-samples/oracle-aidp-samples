export function graphDiagram(graph) {
    const section = document.createElement('section');
    section.className = 'card';
    const heading = document.createElement('h2');
    heading.textContent = 'Backend custom agent graph';
    section.append(heading);
    const types = {
        reasoning: { label: 'LLM agent node', fill: '#edf0ff' },
        tool: { label: 'Tool node', fill: '#fff2df' },
        python: { label: 'Python function node', fill: '#eaf5f1' },
        decision: { label: 'Decision node', fill: '#fff6d9' },
        boundary: { label: 'Graph boundary', fill: '#f3f6f7' },
        unknown: { label: 'Node type unknown', fill: '#f3f6f7' },
    };
    const ns = 'http://www.w3.org/2000/svg';
    const svg = document.createElementNS(ns, 'svg');
    svg.setAttribute('role', 'img');
    svg.setAttribute('aria-label', 'Saved backend graph. ' + graph.nodes.map(node => `${node.label}: ${(types[node.kind] || types.unknown).label}`).join('. '));
    svg.style.width = '100%';
    svg.style.maxWidth = '900px';
    svg.style.display = 'block';
    svg.style.margin = '0 auto';
    const depth = new Map([['START', 0]]);
    for (let pass = 0; pass < graph.nodes.length; pass++)
        for (const edge of graph.edges) {
            if (depth.has(edge.from) && !depth.has(edge.to))
                depth.set(edge.to, depth.get(edge.from) + 1);
        }
    depth.set('END', Math.max(1, ...graph.nodes.filter(n => n.id !== 'END').map(n => depth.get(n.id) || 0)) + 1);
    const levels = new Map();
    const positions = new Map();
    for (const node of graph.nodes) {
        const level = depth.get(node.id) || 0;
        levels.set(level, [...(levels.get(level) || []), node]);
    }
    const width = Math.max(500, 236 + (Math.max(...[...levels.values()].map(row => row.length)) - 1) * 240) + 100;
    const height = 90 + Math.max(...depth.values()) * 142;
    for (const [level, row] of levels)
        row.forEach((node, index) => {
            positions.set(node.id, { x: (width - (row.length - 1) * 240) / 2 + index * 240, y: 45 + level * 142 });
        });
    const halfHeight = (node) => node.kind === 'boundary' ? 26 : node.kind === 'decision' ? 54 : 38;
    const nodes = new Map(graph.nodes.map(node => [node.id, node]));
    svg.setAttribute('viewBox', `0 0 ${width} ${height}`);
    const marker = document.createElementNS(ns, 'marker');
    marker.id = 'backend-graph-arrow';
    for (const [key, value] of Object.entries({ viewBox: '0 0 10 10', refX: '9', refY: '5', markerWidth: '7', markerHeight: '7', orient: 'auto-start-reverse' }))
        marker.setAttribute(key, value);
    const arrow = document.createElementNS(ns, 'path');
    arrow.setAttribute('d', 'M 0 0 L 10 5 L 0 10 z');
    arrow.setAttribute('fill', '#52626a');
    marker.append(arrow);
    const defs = document.createElementNS(ns, 'defs');
    defs.append(marker);
    svg.append(defs);
    for (const edge of graph.edges) {
        const from = positions.get(edge.from), to = positions.get(edge.to);
        if (!from || !to)
            continue;
        const path = document.createElementNS(ns, 'path');
        const startY = from.y + halfHeight(nodes.get(edge.from)), endY = to.y - halfHeight(nodes.get(edge.to));
        const middle = (startY + endY) / 2;
        const halfWidth = (id) => nodes.get(id)?.kind === 'decision' ? 54 : nodes.get(id)?.kind === 'boundary' ? 70 : 106;
        path.setAttribute('d', to.y <= from.y
            ? `M ${from.x + halfWidth(edge.from)} ${from.y} C ${width - 12} ${from.y}, ${width - 12} ${to.y}, ${to.x + halfWidth(edge.to)} ${to.y}`
            : `M ${from.x} ${startY} C ${from.x} ${middle}, ${to.x} ${middle}, ${to.x} ${endY}`);
        path.setAttribute('fill', 'none');
        path.setAttribute('stroke', '#52626a');
        path.setAttribute('stroke-width', '2');
        path.setAttribute('marker-end', 'url(#backend-graph-arrow)');
        svg.append(path);
    }
    for (const node of graph.nodes) {
        const point = positions.get(node.id);
        const group = document.createElementNS(ns, 'g');
        const type = types[node.kind] || types.unknown;
        const shape = document.createElementNS(ns, node.kind === 'decision' ? 'polygon' : 'rect');
        const boundary = node.kind === 'boundary';
        const attrs = node.kind === 'decision'
            ? { points: `${point.x},${point.y - 54} ${point.x + 98},${point.y} ${point.x},${point.y + 54} ${point.x - 98},${point.y}` }
            : { x: String(point.x - (boundary ? 66 : 98)), y: String(point.y - halfHeight(node)),
                width: boundary ? '132' : '196', height: String(halfHeight(node) * 2), rx: boundary ? '26' : '6' };
        for (const [key, value] of Object.entries({ ...attrs, fill: type.fill, stroke: '#677c82' }))
            shape.setAttribute(key, value);
        group.append(shape);
        const title = document.createElementNS(ns, 'title');
        title.textContent = `${node.label}: ${type.label}${node.function ? ' · ' + node.function : ''}`
            + (node.routing ? `\nPython routing (visual node): ${node.routing}` : '')
            + (node.line ? `\nSource line ${node.line}` : '');
        group.append(title);
        const subtitle = node.kind === 'decision' ? 'Python routing' : boundary ? (node.id === 'START' ? 'Graph entry' : 'Graph exit') : type.label;
        for (const [offset, text, size] of [[-5, node.label, '16'], [17, subtitle, '14']]) {
            const label = document.createElementNS(ns, 'text');
            label.setAttribute('x', String(point.x));
            label.setAttribute('y', String(point.y + offset));
            label.setAttribute('text-anchor', 'middle');
            label.setAttribute('font-size', size);
            label.setAttribute('fill', '#18363d');
            label.textContent = text;
            group.append(label);
        }
        svg.append(group);
    }
    const scroll = document.createElement('div');
    scroll.style.overflowX = 'auto';
    scroll.append(svg);
    section.append(scroll);
    const note = document.createElement('p');
    note.textContent = graph.note + (graph.complete ? '' : ' Some dynamic routes could not be derived.');
    section.append(note);
    const tools = document.createElement('div');
    tools.className = 'flow';
    for (const tool of graph.tools) {
        const card = document.createElement('div');
        card.className = 'node';
        card.style.backgroundColor = types.tool.fill;
        const name = document.createElement('strong'), type = document.createElement('div');
        name.textContent = tool.label;
        type.textContent = 'Tool';
        card.append(name, type);
        card.title = tool.class;
        tools.append(card);
    }
    const label = document.createElement('h3');
    label.textContent = 'Registered custom tools';
    section.append(label, tools);
    const details = document.createElement('details'), summary = document.createElement('summary'), source = document.createElement('pre');
    summary.textContent = 'Declared nodes and routing details';
    source.textContent = JSON.stringify(graph, null, 2);
    details.append(summary, source);
    section.append(details);
    return section;
}
