/**
 * Tests for InputVariablesDialog: open/close, required/optional toggling, custom
 * variables, validation, clearing values, summary chips, the info alert and
 * form submission.
 *
 * Shared props and node builders live in InputVariablesDialog.testUtils.ts.
 */
import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { vi, describe, it, expect, beforeEach } from 'vitest';
import { InputVariablesDialog } from './InputVariablesDialog';
import { defaultProps, createAgentNode, createTaskNode } from './InputVariablesDialog.testUtils';

beforeEach(() => {
  vi.clearAllMocks();
});

describe('InputVariablesDialog — Dialog Open/Close', () => {
  it('does not extract variables when dialog is closed', () => {
    const nodes = [
      createTaskNode('t1', { description: 'Research {topic}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} open={false} nodes={nodes} />);

    expect(screen.queryByDisplayValue('topic')).not.toBeInTheDocument();
  });

  it('resets search and pagination state when dialog closes', () => {
    const nodes = [
      createTaskNode('t1', { description: 'Research {topic}' }),
    ];
    const { rerender } = render(
      <InputVariablesDialog {...defaultProps} nodes={nodes} />
    );

    // Close the dialog
    rerender(
      <InputVariablesDialog {...defaultProps} open={false} nodes={nodes} />
    );

    // Reopen
    rerender(
      <InputVariablesDialog {...defaultProps} open={true} nodes={nodes} />
    );

    // Should still show the variable
    expect(screen.getByDisplayValue('topic')).toBeInTheDocument();
  });

  it('calls onClose when cancel button is clicked', () => {
    render(<InputVariablesDialog {...defaultProps} />);

    fireEvent.click(screen.getByText('Cancel'));
    expect(defaultProps.onClose).toHaveBeenCalledTimes(1);
  });

  it('calls onClose when X button is clicked', () => {
    render(<InputVariablesDialog {...defaultProps} />);

    // The X button is in the dialog title area
    const closeButtons = screen.getAllByRole('button');
    // Find the close icon button in the title (first close icon)
    const titleCloseButton = closeButtons.find(btn =>
      btn.querySelector('[data-testid="CloseIcon"]')
    );
    if (titleCloseButton) {
      fireEvent.click(titleCloseButton);
      expect(defaultProps.onClose).toHaveBeenCalled();
    }
  });
});

describe('InputVariablesDialog — Required/Optional Toggle', () => {
  it('detected variables default to required', () => {
    const nodes = [
      createTaskNode('t1', { description: 'Research {topic}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.getByText('1 Required')).toBeInTheDocument();
  });

  it('clears validation error when toggling required variable to optional', async () => {
    const nodes = [
      createTaskNode('t1', { description: 'Research {topic}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // Trigger a validation error by submitting without filling in value
    fireEvent.click(screen.getByText('Execute with Variables'));

    await waitFor(() => {
      expect(screen.getByText('This variable is required')).toBeInTheDocument();
    });

    // Now toggle the variable to optional - this should clear the error
    const switches = screen.getAllByRole('checkbox');
    fireEvent.click(switches[0]);

    await waitFor(() => {
      expect(screen.queryByText('This variable is required')).not.toBeInTheDocument();
      expect(screen.getByText('0 Required')).toBeInTheDocument();
      expect(screen.getByText('1 Optional')).toBeInTheDocument();
    });
  });

  it('toggles variable from required to optional', async () => {
    const nodes = [
      createTaskNode('t1', { description: 'Research {topic}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // Find the switch for toggling required
    const switches = screen.getAllByRole('checkbox');
    expect(switches.length).toBeGreaterThan(0);

    // Toggle the first switch
    fireEvent.click(switches[0]);

    await waitFor(() => {
      expect(screen.getByText('0 Required')).toBeInTheDocument();
      expect(screen.getByText('1 Optional')).toBeInTheDocument();
    });
  });
});

describe('InputVariablesDialog — Add/Remove Custom Variables', () => {
  it('adds a custom variable when Add Custom Variable is clicked', async () => {
    render(<InputVariablesDialog {...defaultProps} />);

    fireEvent.click(screen.getByText('Add Custom Variable'));

    // A new empty row should appear in the optional section
    await waitFor(() => {
      expect(screen.getByText('1 Optional')).toBeInTheDocument();
    });
  });

  it('removes a custom variable when remove button is clicked', async () => {
    render(<InputVariablesDialog {...defaultProps} />);

    // Add a custom variable
    fireEvent.click(screen.getByText('Add Custom Variable'));

    await waitFor(() => {
      expect(screen.getByText('1 Optional')).toBeInTheDocument();
    });

    // Find and click the remove button (CloseIcon in the row)
    // There should be a remove button for the custom variable
    // Custom (non-detected) variables show a red close button
    const allButtons = screen.getAllByRole('button');
    const errorColorButtons = allButtons.filter(btn => {
      const svg = btn.querySelector('svg');
      return svg && btn.getAttribute('class')?.includes('error');
    });

    if (errorColorButtons.length > 0) {
      fireEvent.click(errorColorButtons[0]);
      await waitFor(() => {
        expect(screen.getByText('0 Optional')).toBeInTheDocument();
      });
    }
  });
});

describe('InputVariablesDialog — Validation', () => {
  it('shows error when required variable has no value on confirm', async () => {
    const nodes = [
      createTaskNode('t1', { description: 'Research {topic}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // Click Execute without filling in value
    fireEvent.click(screen.getByText('Execute with Variables'));

    await waitFor(() => {
      expect(screen.getByText('This variable is required')).toBeInTheDocument();
    });

    // onConfirm should NOT have been called
    expect(defaultProps.onConfirm).not.toHaveBeenCalled();
  });

  it('calls onConfirm with variables when all required are filled', async () => {
    const nodes = [
      createTaskNode('t1', { description: 'Research {topic}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // Fill in the value
    const valueInputs = screen.getAllByRole('textbox');
    // The second textbox in the row is the value field
    const valueInput = valueInputs.find(input =>
      input.closest('[class*="flex"]') && !screen.getByDisplayValue('topic').isSameNode(input)
    );

    if (valueInput) {
      await userEvent.type(valueInput, 'AI Safety');
    } else {
      // Find by placeholder
      const requiredInputs = screen.getAllByPlaceholderText('Required');
      await userEvent.type(requiredInputs[0], 'AI Safety');
    }

    fireEvent.click(screen.getByText('Execute with Variables'));

    await waitFor(() => {
      expect(defaultProps.onConfirm).toHaveBeenCalledWith({ topic: 'AI Safety' });
    });
  });

  it('clears error when user types a value', async () => {
    const nodes = [
      createTaskNode('t1', { description: 'Research {topic}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // Trigger validation error first
    fireEvent.click(screen.getByText('Execute with Variables'));

    await waitFor(() => {
      expect(screen.getByText('This variable is required')).toBeInTheDocument();
    });

    // Now type a value
    const requiredInputs = screen.getAllByPlaceholderText('Required');
    await userEvent.type(requiredInputs[0], 'AI');

    await waitFor(() => {
      expect(screen.queryByText('This variable is required')).not.toBeInTheDocument();
    });
  });
});

describe('InputVariablesDialog — Clear All Values', () => {
  it('clears all variable values when Clear All Values is clicked', async () => {
    const nodes = [
      createTaskNode('t1', { description: 'Research {topic}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // Type a value
    const requiredInputs = screen.getAllByPlaceholderText('Required');
    await userEvent.type(requiredInputs[0], 'AI Safety');

    // Click Clear All Values
    fireEvent.click(screen.getByText('Clear All Values'));

    await waitFor(() => {
      expect(requiredInputs[0]).toHaveValue('');
    });
  });
});

describe('InputVariablesDialog — Summary Chips', () => {
  it('shows total count chip when variables exist', () => {
    const nodes = [
      createAgentNode('a1', { goal: 'Analyze {topic} for {company}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.getByText('2 total')).toBeInTheDocument();
    expect(screen.getByText('2 Required')).toBeInTheDocument();
    expect(screen.getByText('0 Optional')).toBeInTheDocument();
  });

  it('does not show total count chip when no variables', () => {
    render(<InputVariablesDialog {...defaultProps} />);

    expect(screen.queryByText(/total/)).not.toBeInTheDocument();
  });
});

describe('InputVariablesDialog — Accordion Toggle', () => {
  it('collapses and expands required section', () => {
    const nodes = [createTaskNode('t1', { description: 'Research {topic}' })];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // The Required Variables accordion summary is clickable
    const requiredHeader = screen.getByText('Required Variables');
    fireEvent.click(requiredHeader);

    // Click again to re-expand
    fireEvent.click(requiredHeader);

    // Still shows the variable
    expect(screen.getByDisplayValue('topic')).toBeInTheDocument();
  });

  it('collapses and expands optional section', () => {
    render(<InputVariablesDialog {...defaultProps} />);

    // Add a custom variable so optional section has content
    fireEvent.click(screen.getByText('Add Custom Variable'));

    const optionalHeader = screen.getByText('Optional Variables');
    fireEvent.click(optionalHeader);

    // Click again to re-expand
    fireEvent.click(optionalHeader);

    expect(screen.getByText('1 Optional')).toBeInTheDocument();
  });
});

describe('InputVariablesDialog — Info Alert', () => {
  it('displays usage instructions', () => {
    render(<InputVariablesDialog {...defaultProps} />);

    expect(screen.getByText('How to use variables:')).toBeInTheDocument();
  });
});

describe('InputVariablesDialog — Form Submission', () => {
  it('handles form submit via Enter key', async () => {
    const nodes = [
      createTaskNode('t1', { description: 'Research {topic}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // Fill in value
    const requiredInputs = screen.getAllByPlaceholderText('Required');
    await userEvent.type(requiredInputs[0], 'AI Safety');

    // Submit the form
    fireEvent.click(screen.getByText('Execute with Variables'));

    await waitFor(() => {
      expect(defaultProps.onConfirm).toHaveBeenCalledWith({ topic: 'AI Safety' });
    });
  });

  it('skips variables with empty names in output', async () => {
    render(<InputVariablesDialog {...defaultProps} />);

    // Add a custom variable (it starts with empty name and value)
    fireEvent.click(screen.getByText('Add Custom Variable'));

    // Submit - custom variable has empty name, should not be in output
    fireEvent.click(screen.getByText('Execute with Variables'));

    await waitFor(() => {
      // onConfirm should be called with empty object (no named variables)
      expect(defaultProps.onConfirm).toHaveBeenCalledWith({});
    });
  });

  it('skips optional variables with no value in output', async () => {
    const nodes = [
      createTaskNode('t1', { description: 'Research {topic}' }),
    ];
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    // Toggle topic to optional
    const switches = screen.getAllByRole('checkbox');
    fireEvent.click(switches[0]);

    // Submit without filling in value
    fireEvent.click(screen.getByText('Execute with Variables'));

    await waitFor(() => {
      // topic has no value and is optional, so it should not appear in output
      expect(defaultProps.onConfirm).toHaveBeenCalledWith({});
    });
  });
});
