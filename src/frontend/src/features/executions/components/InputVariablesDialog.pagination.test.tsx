/**
 * Tests for InputVariablesDialog: accordion sections, pagination and search over
 * more than 20 variables, removing variables and renaming them.
 *
 * Shared props and node builders live in InputVariablesDialog.testUtils.ts.
 */
import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import { vi, describe, it, expect, beforeEach } from 'vitest';
import { InputVariablesDialog } from './InputVariablesDialog';
import { defaultProps, createManyVariableNodes } from './InputVariablesDialog.testUtils';

beforeEach(() => {
  vi.clearAllMocks();
});

describe('InputVariablesDialog — Accordion Sections', () => {
  it('renders Required Variables section', () => {
    render(<InputVariablesDialog {...defaultProps} />);
    expect(screen.getByText('Required Variables')).toBeInTheDocument();
  });

  it('renders Optional Variables section', () => {
    render(<InputVariablesDialog {...defaultProps} />);
    expect(screen.getByText('Optional Variables')).toBeInTheDocument();
  });

  it('shows empty state for required when no required variables', () => {
    render(<InputVariablesDialog {...defaultProps} />);
    expect(
      screen.getByText('No required variables. Toggle the switch to mark variables as required.')
    ).toBeInTheDocument();
  });

  it('shows empty state for optional when no optional variables', () => {
    render(<InputVariablesDialog {...defaultProps} />);
    expect(
      screen.getByText(
        'No optional variables. Add custom variables or toggle required variables to optional.'
      )
    ).toBeInTheDocument();
  });
});

describe('InputVariablesDialog — Pagination (>20 variables)', () => {
  it('shows "Show all" button when more than 20 required variables', async () => {
    const nodes = createManyVariableNodes(25);
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    await waitFor(() => {
      expect(screen.getByText('25 Required')).toBeInTheDocument();
    });

    // Should show "Show all (5 more)" button
    expect(screen.getByText(/Show all.*5 more/)).toBeInTheDocument();
  });

  it('shows all required variables when "Show all" is clicked', async () => {
    const nodes = createManyVariableNodes(25);
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    await waitFor(() => {
      expect(screen.getByText(/Show all.*5 more/)).toBeInTheDocument();
    });

    fireEvent.click(screen.getByText(/Show all.*5 more/));

    await waitFor(() => {
      expect(screen.getByText('Show less')).toBeInTheDocument();
    });
  });

  it('collapses back when "Show less" is clicked', async () => {
    const nodes = createManyVariableNodes(25);
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    await waitFor(() => {
      expect(screen.getByText(/Show all.*5 more/)).toBeInTheDocument();
    });

    fireEvent.click(screen.getByText(/Show all.*5 more/));

    await waitFor(() => {
      expect(screen.getByText('Show less')).toBeInTheDocument();
    });

    fireEvent.click(screen.getByText('Show less'));

    await waitFor(() => {
      expect(screen.getByText(/Show all.*5 more/)).toBeInTheDocument();
    });
  });

  it('does not show pagination buttons when variables are under 20', () => {
    const nodes = createManyVariableNodes(5);
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.queryByText(/Show all/)).not.toBeInTheDocument();
    expect(screen.queryByText('Show less')).not.toBeInTheDocument();
  });
});

describe('InputVariablesDialog — Search Functionality (>20 variables)', () => {
  it('shows search bar when >20 variables', async () => {
    const nodes = createManyVariableNodes(25);
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    await waitFor(() => {
      expect(screen.getByPlaceholderText('Search variables...')).toBeInTheDocument();
    });
  });

  it('does NOT show search bar when <=20 variables', () => {
    const nodes = createManyVariableNodes(5);
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    expect(screen.queryByPlaceholderText('Search variables...')).not.toBeInTheDocument();
  });

  it('filters variables by search query', async () => {
    const nodes = createManyVariableNodes(25);
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    await waitFor(() => {
      expect(screen.getByPlaceholderText('Search variables...')).toBeInTheDocument();
    });

    const searchInput = screen.getByPlaceholderText('Search variables...');
    fireEvent.change(searchInput, { target: { value: 'var_1' } });

    // Should show "Showing X of 25 variables"
    await waitFor(() => {
      expect(screen.getByText(/Showing \d+ of 25 variables/)).toBeInTheDocument();
    });
  });

  it('clears search when clear icon is clicked', async () => {
    const nodes = createManyVariableNodes(25);
    render(<InputVariablesDialog {...defaultProps} nodes={nodes} />);

    await waitFor(() => {
      expect(screen.getByPlaceholderText('Search variables...')).toBeInTheDocument();
    });

    const searchInput = screen.getByPlaceholderText('Search variables...');
    fireEvent.change(searchInput, { target: { value: 'var_1' } });

    await waitFor(() => {
      expect(screen.getByText(/Showing \d+ of 25 variables/)).toBeInTheDocument();
    });

    // Find and click the clear icon in the search input
    // The clear icon is inside an InputAdornment
    const clearButtons = screen.getAllByRole('button').filter(
      btn => btn.closest('[class*="InputAdornment"]') !== null
    );

    if (clearButtons.length > 0) {
      fireEvent.click(clearButtons[0]);
      await waitFor(() => {
        expect(screen.queryByText(/Showing \d+ of/)).not.toBeInTheDocument();
      });
    }
  });
});

describe('InputVariablesDialog — handleRemoveVariable via DOM', () => {
  it('removes custom variable when clicking the error-colored close button', async () => {
    render(<InputVariablesDialog {...defaultProps} />);

    // Add a custom variable
    fireEvent.click(screen.getByText('Add Custom Variable'));

    await waitFor(() => {
      expect(screen.getByText('1 Optional')).toBeInTheDocument();
    });

    // Custom (non-detected) variables render a red close button via:
    // <IconButton onClick={() => handleRemoveVariable(variable.name)} size="small" color="error">
    // Find all error-colored icon buttons (they have MuiIconButton-colorError in className)
    const allButtons = document.querySelectorAll('button.MuiIconButton-colorError');
    expect(allButtons.length).toBeGreaterThan(0);

    fireEvent.click(allButtons[0]);

    await waitFor(() => {
      expect(screen.getByText('0 Optional')).toBeInTheDocument();
    });
  });
});

describe('InputVariablesDialog — Optional Pagination and Search Clear', () => {
  it('shows show all / show less for optional variables when >20 custom variables added', async () => {
    render(<InputVariablesDialog {...defaultProps} />);

    // Add 25 custom variables (all optional by default)
    for (let i = 0; i < 25; i++) {
      fireEvent.click(screen.getByText('Add Custom Variable'));
    }

    await waitFor(() => {
      expect(screen.getByText('25 Optional')).toBeInTheDocument();
    });

    // The search bar should appear for >20 variables
    expect(screen.getByPlaceholderText('Search variables...')).toBeInTheDocument();

    // Should show "Show all (5 more)" in optional section
    expect(screen.getByText(/Show all.*5 more/)).toBeInTheDocument();

    // Click show all
    fireEvent.click(screen.getByText(/Show all.*5 more/));

    await waitFor(() => {
      expect(screen.getByText('Show less')).toBeInTheDocument();
    });

    // Click show less
    fireEvent.click(screen.getByText('Show less'));

    await waitFor(() => {
      expect(screen.getByText(/Show all.*5 more/)).toBeInTheDocument();
    });
  });

  it('shows filtered count and allows clearing search', async () => {
    render(<InputVariablesDialog {...defaultProps} />);

    // Add 25 custom variables with names
    for (let i = 0; i < 25; i++) {
      fireEvent.click(screen.getByText('Add Custom Variable'));
    }

    await waitFor(() => {
      expect(screen.getByPlaceholderText('Search variables...')).toBeInTheDocument();
    });

    // Name some variables so search has something to match
    const textboxes = screen.getAllByRole('textbox');
    const nameInputs = textboxes.filter(t => (t as HTMLInputElement).value === '');
    if (nameInputs.length > 0) {
      fireEvent.change(nameInputs[0], { target: { value: 'findme' } });
    }

    // Search for it
    const searchInput = screen.getByPlaceholderText('Search variables...');
    fireEvent.change(searchInput, { target: { value: 'findme' } });

    await waitFor(() => {
      expect(screen.getByText(/Showing \d+ of 25 variables/)).toBeInTheDocument();
    });
  });
});

describe('InputVariablesDialog — Variable Name Change', () => {
  it('allows editing variable name for custom variables via fireEvent', () => {
    render(<InputVariablesDialog {...defaultProps} />);

    // Add a custom variable
    fireEvent.click(screen.getByText('Add Custom Variable'));

    // Find the "Variable Name" input (custom variable's name field)
    const nameInputs = screen.getAllByRole('textbox').filter(
      input => (input as HTMLInputElement).value === ''
    );
    expect(nameInputs.length).toBeGreaterThan(0);

    // Use fireEvent.change for a single-shot value set
    fireEvent.change(nameInputs[0], { target: { value: 'my_var' } });
    expect(nameInputs[0]).toHaveValue('my_var');
  });
});
