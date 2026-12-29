/**
 * Tests for InputVariablesDialog: variable extraction (identifier-only regex, CSS/JS
 * brace content ignored, checked fields, Flow crew nodes) and the Reveal.js case.
 *
 * Shared props and node builders live in InputVariablesDialog.testUtils.ts.
 */
import { render, screen, fireEvent, act } from '@testing-library/react';
import { vi, describe, it, expect, beforeEach } from 'vitest';
import { InputVariablesDialog } from './InputVariablesDialog';
import type { Node } from 'reactflow';
import {
  defaultProps,
  createAgentNode,
  createTaskNode,
  createOtherNode,
} from './InputVariablesDialog.testUtils';

beforeEach(() => {
  vi.clearAllMocks();
});

describe('InputVariablesDialog — Variable Extraction Regex', () => {
  it('extracts simple variables like {topic}', () => {
    const nodes = [
      createTaskNode('t1', { description: 'Research about {topic}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.getByDisplayValue('topic')).toBeInTheDocument();
  });

  it('extracts variables with underscores like {user_name}', () => {
    const nodes = [
      createTaskNode('t1', { description: 'Hello {user_name}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.getByDisplayValue('user_name')).toBeInTheDocument();
  });

  it('extracts variables with hyphens like {date-range}', () => {
    const nodes = [
      createTaskNode('t1', { description: 'Filter by {date-range}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.getByDisplayValue('date-range')).toBeInTheDocument();
  });

  it('extracts variables starting with underscore like {_private}', () => {
    const nodes = [
      createTaskNode('t1', { description: 'Use {_private} config' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.getByDisplayValue('_private')).toBeInTheDocument();
  });
});

describe('InputVariablesDialog — multiple variables and CSS braces', () => {
  it('extracts multiple variables from one field', () => {
    const nodes = [
      createAgentNode('a1', { goal: 'Analyze {topic} for {company} in {year}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.getByDisplayValue('topic')).toBeInTheDocument();
    expect(screen.getByDisplayValue('company')).toBeInTheDocument();
    expect(screen.getByDisplayValue('year')).toBeInTheDocument();
  });

  it('deduplicates variables across nodes and fields', () => {
    const nodes = [
      createAgentNode('a1', { goal: 'Analyze {topic}', role: 'Expert on {topic}' }),
      createTaskNode('t1', { description: 'Research {topic}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // Should only appear once
    const topicFields = screen.getAllByDisplayValue('topic');
    expect(topicFields).toHaveLength(1);
  });

  it('does NOT extract CSS content like { overflow: hidden; }', () => {
    const nodes = [
      createTaskNode('t1', {
        description: 'Create HTML with CSS: .reveal .slides section { overflow: hidden; }',
      }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // The dialog title shows "Input Variables" but no variable rows should appear
    expect(screen.queryByDisplayValue('overflow: hidden;')).not.toBeInTheDocument();
    expect(screen.queryByDisplayValue(' overflow: hidden; ')).not.toBeInTheDocument();
  });

  it('does NOT extract CSS with font-size like { font-size: 1.5em; margin-bottom: 0.4em; }', () => {
    const nodes = [
      createTaskNode('t1', {
        description: '.reveal h2 { font-size: 1.5em; margin-bottom: 0.4em; }',
      }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.queryByDisplayValue('font-size: 1.5em; margin-bottom: 0.4em;')).not.toBeInTheDocument();
  });
});

describe('InputVariablesDialog — JS config, spaces and numbers', () => {
  it('does NOT extract JS config like { width: 960, height: 700, margin: 0.1 }', () => {
    const nodes = [
      createTaskNode('t1', {
        description: 'Reveal.initialize({ width: 960, height: 700, margin: 0.1, center: true })',
      }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.queryByDisplayValue('width: 960, height: 700, margin: 0.1, center: true')).not.toBeInTheDocument();
  });

  it('does NOT extract content with spaces like { some text }', () => {
    const nodes = [
      createTaskNode('t1', { description: 'Use { some text } in output' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.queryByDisplayValue('some text')).not.toBeInTheDocument();
    expect(screen.queryByDisplayValue(' some text ')).not.toBeInTheDocument();
  });

  it('does NOT extract content starting with a number like {123}', () => {
    const nodes = [
      createTaskNode('t1', { description: 'Item {123}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.queryByDisplayValue('123')).not.toBeInTheDocument();
  });

  it('correctly handles mixed valid variables and CSS braces', () => {
    const nodes = [
      createTaskNode('t1', {
        description:
          'Create a {format} presentation about {topic}. Include CSS: .reveal h1 { font-size: 2em; } and init with Reveal.initialize({ width: 960 })',
      }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // Valid variables should be extracted
    expect(screen.getByDisplayValue('format')).toBeInTheDocument();
    expect(screen.getByDisplayValue('topic')).toBeInTheDocument();

    // CSS/JS content should NOT be extracted
    expect(screen.queryByDisplayValue('font-size: 2em;')).not.toBeInTheDocument();
    expect(screen.queryByDisplayValue('width: 960')).not.toBeInTheDocument();
  });
});

describe('InputVariablesDialog — checked fields and ignored values', () => {
  it('extracts variables from all checked fields: role, goal, backstory, description, expected_output, label', () => {
    const nodes = [
      createAgentNode('a1', {
        role: 'Expert in {field}',
        goal: 'Analyze {target}',
        backstory: 'Trained on {dataset}',
      }),
      createTaskNode('t1', {
        description: 'Research {subject}',
        expected_output: 'Report about {output_type}',
        label: 'Task for {client}',
      }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.getByDisplayValue('field')).toBeInTheDocument();
    expect(screen.getByDisplayValue('target')).toBeInTheDocument();
    expect(screen.getByDisplayValue('dataset')).toBeInTheDocument();
    expect(screen.getByDisplayValue('subject')).toBeInTheDocument();
    expect(screen.getByDisplayValue('output_type')).toBeInTheDocument();
    expect(screen.getByDisplayValue('client')).toBeInTheDocument();
  });

  it('ignores node types that carry no crew', () => {
    // `crewNode` USED to be listed here. It is now scanned deliberately: a
    // flow canvas is made of crew nodes, and skipping them is what left the
    // dialog empty — and then unopened — for every flow with an input.
    const nodes = [
      createOtherNode('f1', 'flowNode', { description: 'Flow with {variable}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.queryByDisplayValue('variable')).not.toBeInTheDocument();
  });

  it('ignores non-string field values', () => {
    const nodes = [
      createAgentNode('a1', {
        role: 123,
        goal: null,
        backstory: undefined,
        description: true,
      }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // No variables should be detected, so we check via the chip count
    expect(screen.getByText('0 Required')).toBeInTheDocument();
  });
});

describe('InputVariablesDialog — Flow crew nodes', () => {
  // The shape a saved flow actually has: the placeholder is not on the node,
  // it is nested inside the referenced crew's task text. Without the deep
  // walk the dialog opened empty and the run went ahead with `{topic}`
  // unreplaced.
  const crewNode = (id: string, description: string): Node => ({
    id,
    type: 'crewNode',
    position: { x: 0, y: 0 },
    data: {
      label: 'Gather News',
      crewName: 'Gather News',
      allTasks: [{ id: 't1', name: 'Gather News by Topic', description }],
      selectedTasks: [],
    },
  });

  it('finds a placeholder nested in the referenced crew task', () => {
    render(
      <InputVariablesDialog
        {...defaultProps}
        nodes={[crewNode('crew-1', 'Collect news about a specified {topic}.')]}
      />
    );

    expect(screen.getByDisplayValue('topic')).toBeInTheDocument();
  });

  it('passes the collected value back on confirm', async () => {
    const onConfirm = vi.fn();
    render(
      <InputVariablesDialog
        {...defaultProps}
        onConfirm={onConfirm}
        nodes={[crewNode('crew-1', 'Collect news about a specified {topic}.')]}
      />
    );

    const value = screen.getAllByLabelText(/Value/i)[0];
    await act(async () => {
      fireEvent.change(value, { target: { value: 'swiss news' } });
    });
    await act(async () => {
      fireEvent.click(screen.getByText('Execute with Variables'));
    });

    expect(onConfirm).toHaveBeenCalledWith({ topic: 'swiss news' });
  });
});

describe('InputVariablesDialog — Reveal.js Edge Case (original bug)', () => {
  it('does NOT extract any false variables from a full reveal.js task description', () => {
    const revealDescription = `Create a reveal.js presentation about the latest Swiss news. Generate a single HTML file using reveal.js 5.1.0 from jsDelivr CDN. Include required CSS: .reveal .slides section { overflow: hidden; } .reveal h1 { font-size: 2.2em; margin-bottom: 0.5em; } .reveal h2 { font-size: 1.5em; margin-bottom: 0.4em; } .reveal ul, .reveal ol { font-size: 0.85em; max-height: 60vh; overflow: hidden; margin-left: 1em; } .reveal li { margin: 0.4em 0; line-height: 1.3; } .reveal img { max-height: 45vh; max-width: 85%; display: block; margin: 0 auto; } .reveal p { font-size: 0.9em; max-height: 50vh; overflow: hidden; }. Initialize with: Reveal.initialize({ width: 960, height: 700, margin: 0.1, center: true, hash: true, slideNumber: true, transition: 'slide' }).`;

    const nodes = [
      createTaskNode('t1', { description: revealDescription }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // No variables should be detected
    expect(screen.getByText('0 Required')).toBeInTheDocument();
    expect(screen.getByText('0 Optional')).toBeInTheDocument();
  });

  it('extracts only real variables from reveal.js description that also contains actual variables', () => {
    const description = `Create a {format} presentation about {topic}. Include CSS: .reveal h1 { font-size: 2.2em; } Initialize with: Reveal.initialize({ width: 960 })`;

    const nodes = [
      createTaskNode('t1', { description }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // Only format and topic should be detected
    expect(screen.getByDisplayValue('format')).toBeInTheDocument();
    expect(screen.getByDisplayValue('topic')).toBeInTheDocument();
    expect(screen.getByText('2 Required')).toBeInTheDocument();
    expect(screen.getByText('0 Optional')).toBeInTheDocument();
  });
});

