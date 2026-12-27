import {graphDiagram} from './graph.mjs';

const target = document.querySelector('#agent-graph');
try {
  const reply = await fetch('/api/explain', {credentials: 'same-origin'});
  if (!reply.ok) throw new Error('Saved graph is unavailable.');
  const result = await reply.json();
  if (result.graph) {
    target.append(graphDiagram(result.graph));
  } else {
    const note = document.createElement('p');
    note.textContent = result.message || 'No saved graph is available.';
    target.append(note);
  }
} catch {
  const note = document.createElement('p');
  note.textContent = 'Saved graph is unavailable; inspect the source in AIDP.';
  target.append(note);
}
