"""Sample questions of a Genie space, from the measures and dimensions of its views."""

from src.services.tools.genie_space_questions import sample_questions_for

SALES = """version: '1.1'
source: main.s.src_ft_sales
dimensions:
  - name: customer_id
    expr: source.customer_id
    display_name: Customer Id
  - name: region
    expr: source.region
    display_name: Region
  - name: fiscal_month
    expr: source.fiscper
    display_name: Fiscal Month
measures:
  - name: net_revenue
    expr: SUM(source.net_revenue)
    comment: "PBI: Net Revenue"
    display_name: Net Revenue
  - name: same_month_flag
    expr: "CASE WHEN 1 = 1 THEN 'Y' ELSE 'N' END"
    comment: "no display format: the value is text or boolean, not a number"
    display_name: Same Month Flag
  - name: gross_margin_pct
    expr: SUM(source.margin) / SUM(source.revenue)
    comment: "PBI: Gross Margin % · APPROXIMATION: the filter is left out"
    display_name: Gross Margin %
"""

COSTS = """version: '1.1'
source: main.s.src_ft_costs
dimensions:
  - name: cost_center_key
    expr: source.cost_center_key
measures:
  - name: total_cost
    expr: SUM(source.cost)
"""


def deployer_answer() -> dict:
    return {
        "deployment_results": {
            "FT_Sales": {"status": "deployed", "view_name": "main.s.ft_sales"},
            "FT_Costs": {"status": "deployed", "view_name": "main.s.ft_costs"},
            "FT_Gone": {"status": "failed", "view_name": "main.s.ft_gone"},
        },
        "yaml": {"FT_Sales": SALES, "FT_Costs": COSTS, "FT_Gone": SALES},
    }


def test_questions_name_the_measures_and_dimensions_of_the_views():
    questions = sample_questions_for(
        deployer_answer(), ["main.s.ft_costs", "main.s.ft_sales"], "main", "s"
    )

    assert questions[:2] == [
        "What is the total cost?",
        "What is the net revenue by region?",
    ]
    assert all("revenue last month" not in q for q in questions)


def test_an_exact_number_measure_is_asked_before_a_flag_or_an_approximation():
    questions = sample_questions_for(
        deployer_answer(), ["main.s.ft_sales"], "main", "s"
    )

    assert questions[0] == "What is the net revenue by region?"
    assert not any("Same Month Flag".lower() in q.lower() for q in questions)
    assert not any("gross margin" in q.lower() for q in questions)


def test_more_questions_of_one_view_when_it_is_the_only_one():
    questions = sample_questions_for(
        deployer_answer(), ["main.s.ft_sales"], "main", "s"
    )

    assert "How does the net revenue change by fiscal month?" in questions
    assert len(questions) == len(set(questions))


def test_only_views_in_the_space_are_asked_about():
    questions = sample_questions_for(
        deployer_answer(), ["main.s.ft_costs"], "main", "s"
    )

    assert questions == ["What is the total cost?"]


def test_a_generator_answer_maps_its_keys_to_the_deployed_names():
    answer = {"yaml": {"FT_Costs": COSTS}}

    assert sample_questions_for(answer, ["main.s.ft_costs"], "main", "s") == [
        "What is the total cost?"
    ]


def test_the_limit_and_bad_input():
    many = sample_questions_for(
        deployer_answer(), ["main.s.ft_costs", "main.s.ft_sales"], "main", "s", limit=1
    )
    assert many == ["What is the total cost?"]
    assert sample_questions_for(None, ["main.s.ft_sales"], "main", "s") == []
    assert (
        sample_questions_for(
            {"yaml": {"FT_Sales": ": not yaml ["}}, ["main.s.ft_sales"], "main", "s"
        )
        == []
    )
