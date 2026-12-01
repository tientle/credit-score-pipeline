import plotly.express as px


# --------------------------------------------------
# DASHBOARD COLOR PALETTE
# --------------------------------------------------

PRIMARY = "#245744"      # Forest green
SECONDARY = "#A65D70"    # Dusty rose
ACCENT = "#793D50"       # Deep rose
SOFT_PINK = "#EAD6D9"
BEIGE = "#F5F1EB"
BACKGROUND = "#FFFFFF"
TEXT = "#29352E"
GRID = "#E5E7EB"


# --------------------------------------------------
# REUSABLE CHART STYLING
# --------------------------------------------------

def style_chart(fig, height=350):
    """
    Apply consistent visual styling across the dashboard.

    Keeping styling in one function ensures that all
    visualizations share the same visual identity.
    """

    fig.update_layout(
        font=dict(
            family="Arial, sans-serif",
            size=14,
            color=TEXT
        ),
        paper_bgcolor=BACKGROUND,
        plot_bgcolor=BACKGROUND,
        height=height,
        margin=dict(l=20, r=40, t=40, b=40),
        hoverlabel=dict(
            bgcolor=BACKGROUND,
            font_color=TEXT
        )
    )

    fig.update_xaxes(
        gridcolor=GRID,
        zeroline=False,
        automargin=True
    )

    fig.update_yaxes(
        gridcolor=GRID,
        zeroline=False,
        automargin=True
    )

    return fig


# --------------------------------------------------
# MODEL PERFORMANCE COMPARISON
# --------------------------------------------------

def model_auc_chart(metrics):
    """
    Compare the ROC-AUC scores of the FICO-only
    and expanded credit risk models.
    """

    # Copy the data to avoid modifying the original
    df = metrics.copy()

    # Use descriptive, reader-friendly model names
    df["model_name"] = df["model"].map({
        "baseline": "FICO-only model",
        "expanded": "Expanded model"
    })

    # Create a horizontal bar chart
    fig = px.bar(
        df,
        x="roc_auc",
        y="model_name",
        orientation="h",
        color="model",
        color_discrete_map={
            "baseline": SECONDARY,
            "expanded": PRIMARY
        },
        category_orders={
            "model_name": [
                "FICO-only model",
                "Expanded model"
            ]
        },
        text="roc_auc"
    )

    # Direct labels improve accessibility because
    # readers do not need to rely on color or hovering
    fig.update_traces(
        texttemplate="%{x:.3f}",
        textposition="outside",
        cliponaxis=False,
        hovertemplate=(
            "%{y}<br>"
            "ROC-AUC: %{x:.3f}"
            "<extra></extra>"
        )
    )

    # Reference line for random ranking performance
    fig.add_vline(
        x=0.5,
        line_dash="dash",
        line_color=TEXT,
        annotation_text="Random ranking",
        annotation_position="top left"
    )

    # Use the complete 0–1 scale to avoid
    # exaggerating differences in model performance
    fig.update_layout(
        showlegend=False,
        xaxis_title="ROC-AUC score",
        yaxis_title=None,
        xaxis_range=[0, 1],
        yaxis_autorange="reversed",
        bargap=0.5
    )

    fig.update_xaxes(dtick=0.25)
    fig.update_yaxes(showgrid=False)

    # Apply our shared visual styling
    return style_chart(fig, height=300)

# --------------------------------------------------
# BORROWER CREDIT SCORE DISTRIBUTION
# --------------------------------------------------

def fico_distribution_chart(data):
    """
    Show the number of analyzed loans in each
    FICO credit score range.
    """

    df = data.copy()

    # Preserve the original credit score ordering
    band_order = df["fico_band"].tolist()

    fig = px.bar(
        df,
        x="loans",
        y="fico_band",
        orientation="h",
        text="loans",
        color_discrete_sequence=[PRIMARY],
        category_orders={
            "fico_band": band_order
        }
    )

    # Display exact loan counts directly on the chart
    fig.update_traces(
        texttemplate="%{x:,.0f}",
        textposition="outside",
        cliponaxis=False,
        hovertemplate=(
            "FICO range: %{y}<br>"
            "Number of loans: %{x:,.0f}"
            "<extra></extra>"
        )
    )

    fig.update_layout(
        showlegend=False,
        xaxis_title="Number of loans",
        yaxis_title="FICO score range",
        yaxis_autorange="reversed",
        bargap=0.35
    )

    # Leave room for numerical labels outside the bars
    fig.update_xaxes(
        range=[0, df["loans"].max() * 1.2],
        tickformat=",d"
    )

    fig.update_yaxes(showgrid=False)

    return style_chart(fig, height=420)

# --------------------------------------------------
# DEFAULT RATE BY CREDIT SCORE
# --------------------------------------------------

def fico_default_rate_chart(data, min_loans=100):
    """
    Show observed default rates across FICO score ranges.

    Exclude groups with very small sample sizes to avoid
    presenting potentially misleading default rates.
    """

    # Apply a minimum sample size for visualization
    df = data.loc[data["loans"] >= min_loans].copy()

    # Preserve the original credit score ordering
    band_order = df["fico_band"].tolist()

    fig = px.line(
        df,
        x="fico_band",
        y="default_rate",
        markers=True,
        text="default_rate",
        color_discrete_sequence=[SECONDARY],
        category_orders={
            "fico_band": band_order
        },
        custom_data=["loans", "defaults"]
    )

    # Display percentages and additional context
    fig.update_traces(
        line=dict(width=3),
        marker=dict(size=9),
        texttemplate="%{y:.1%}",
        textposition="top center",
        hovertemplate=(
            "FICO range: %{x}<br>"
            "Default rate: %{y:.1%}<br>"
            "Total loans: %{customdata[0]:,.0f}<br>"
            "Defaulted loans: %{customdata[1]:,.0f}"
            "<extra></extra>"
        )
    )

    fig.update_layout(
        showlegend=False,
        xaxis_title="FICO score range",
        yaxis_title="Observed default rate"
    )

    # The data stores default rates as proportions,
    # so Plotly formats 0.252863 as 25.3%
    fig.update_yaxes(
        tickformat=".0%",
        range=[0, min(1, df["default_rate"].max() * 1.25)]
    )

    fig.update_xaxes(
        type="category",
        showgrid=False
    )

    return style_chart(fig, height=350)

# --------------------------------------------------
# INTEREST RATES AND DEFAULT RISK
# --------------------------------------------------

def interest_default_chart(data):
    """
    Visualize the relationship between interest rates
    and observed default rates across loan groups.
    """

    df = data.copy()

    # Sort interest rate ranges numerically
    df = df.sort_values("interest_rate_bin")

    # Calculate the midpoint of each interest rate range
    # Example: the 5–6% range is plotted at 5.5%
    df["interest_midpoint"] = (
        df["interest_rate_bin"] + 0.5
    )

    # Each point represents an interest rate group.
    # Circle area represents the number of loans.
    fig = px.scatter(
        df,
        x="interest_midpoint",
        y="default_rate",
        size="loans",
        size_max=35,
        color_discrete_sequence=[PRIMARY],
        custom_data=[
            "interest_rate_label",
            "loans",
            "defaults"
        ]
    )

    fig.update_traces(
        marker=dict(
            opacity=0.8,
            line=dict(
                width=1,
                color=PRIMARY
            )
        ),
        hovertemplate=(
            "Interest rate: %{customdata[0]}%<br>"
            "Default rate: %{y:.1%}<br>"
            "Total loans: %{customdata[1]:,.0f}<br>"
            "Defaulted loans: %{customdata[2]:,.0f}"
            "<extra></extra>"
        )
    )

    fig.update_layout(
        showlegend=False,
        xaxis_title="Interest rate",
        yaxis_title="Observed default rate"
    )

    # Interest rates are already stored as percentages
    fig.update_xaxes(
        ticksuffix="%",
        dtick=5,
        range=[0, 35]
    )

    # Default rates are stored as proportions
    fig.update_yaxes(
        tickformat=".0%",
        range=[0, 0.6],
        dtick=0.1
    )

    return style_chart(fig, height=420)

# --------------------------------------------------
# LOAN SEGMENT COMPARISON
# --------------------------------------------------

def segment_comparison_chart(
    segment,
    segment_column,
    benchmark_column,
    axis_title,
    is_proportion=False
):
    """
    Compare a selected loan segment against its
    overall FICO score group.

    The same function can display interest rates
    or default rates.
    """

    # Extract the two values being compared
    values = [
        float(segment[benchmark_column]),
        float(segment[segment_column])
    ]

    # Convert default rate proportions to percentages
    if is_proportion:
        values = [value * 100 for value in values]

        # Generate descriptive labels based on segment type
    segment_type = str(segment["segment_type"])

    if segment_type == "purpose":
        segment_type = "Loan purpose"
    else:
        segment_type = segment_type.replace("_", " ").title()

    labels = [
        "All loans in FICO range",
        f"{segment_type}: {str(segment['segment_value']).title()}"
    ]

    fig = px.bar(
        x=values,
        y=labels,
        orientation="h",
        color=labels,
        text=values,
        color_discrete_map={
            labels[0]: PRIMARY,
            labels[1]: SECONDARY
        }
    )

    fig.update_traces(
        texttemplate="%{x:.2f}%",
        textposition="outside",
        cliponaxis=False,
        hovertemplate=(
            "%{y}<br>"
            "%{x:.2f}%"
            "<extra></extra>"
        )
    )

    fig.update_layout(
        showlegend=False,
        xaxis_title=axis_title,
        yaxis_title=None,
        yaxis_autorange="reversed",
        bargap=0.5
    )

    fig.update_xaxes(
        ticksuffix="%",
        range=[0, max(values) * 1.25]
    )

    fig.update_yaxes(showgrid=False)

    return style_chart(fig, height=250)

# --------------------------------------------------
# TRAINING AND TESTING SPLIT
# --------------------------------------------------

def train_test_split_chart(split):
    """
    Visualize the proportion of loans allocated
    to training and testing.
    """

    train_count = split["train"]
    test_count = split["test"]
    total = train_count + test_count

    # Calculate the proportion of loans in each set
    train_share = train_count / total
    test_share = test_count / total

    fig = px.bar(
        x=[train_share, test_share],
        y=["Loans", "Loans"],
        color=["Training data", "Test data"],
        orientation="h",
        barmode="stack",
        text=[train_share, test_share],
        color_discrete_map={
            "Training data": PRIMARY,
            "Test data": SECONDARY
        }
    )

    # Display percentages inside each bar segment
    fig.update_traces(
        texttemplate="%{x:.1%}",
        textposition="inside",
        insidetextanchor="middle",
        textfont=dict(
            size=16,
            color="white"
        ),
        hovertemplate=(
            "%{fullData.name}<br>"
            "Share of loans: %{x:.1%}"
            "<extra></extra>"
        )
    )

    fig.update_layout(
        xaxis_title=None,
        yaxis_title=None,
        legend_title_text="",
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.05,
            xanchor="left",
            x=0
        ),
        bargap=0.3
    )

    # Remove unnecessary axes and gridlines
    fig.update_xaxes(
        visible=False,
        range=[0, 1]
    )

    fig.update_yaxes(visible=False)

    return style_chart(fig, height=160)

# --------------------------------------------------
# PRECISION AND RECALL COMPARISON
# --------------------------------------------------

def precision_recall_chart(metrics):
    """
    Compare precision and recall across the
    FICO-only and expanded models.
    """

    df = metrics.copy()

    # Replace internal model names with readable labels
    df["model_name"] = df["model"].map({
        "baseline": "FICO-only model",
        "expanded": "Expanded model"
    })

    # Reshape data from wide to long format
    # for grouped bar visualization
    long_df = df.melt(
        id_vars=["model_name"],
        value_vars=["precision", "recall"],
        var_name="metric",
        value_name="score"
    )

    long_df["metric"] = long_df["metric"].str.title()

    fig = px.bar(
        long_df,
        x="score",
        y="metric",
        color="model_name",
        orientation="h",
        barmode="group",
        text="score",
        color_discrete_map={
            "FICO-only model": SECONDARY,
            "Expanded model": PRIMARY
        },
        category_orders={
            "metric": ["Precision", "Recall"],
            "model_name": [
                "FICO-only model",
                "Expanded model"
            ]
        }
    )

    # Display exact percentages directly on the bars
    fig.update_traces(
        texttemplate="%{x:.1%}",
        textposition="outside",
        cliponaxis=False,
        hovertemplate=(
            "%{y}: %{x:.1%}"
            "<extra>%{fullData.name}</extra>"
        )
    )

    fig.update_layout(
        xaxis_title="Score",
        yaxis_title=None,
        yaxis_autorange="reversed",
        legend_title_text="",
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.05,
            xanchor="left",
            x=0
        ),
        bargap=0.35
    )

    # Both metrics range from 0% to 100%
    fig.update_xaxes(
        tickformat=".0%",
        range=[0, 1],
        dtick=0.25
    )

    fig.update_yaxes(showgrid=False)

    return style_chart(fig, height=330)


# --------------------------------------------------
# CONFUSION MATRIX
# --------------------------------------------------

def confusion_matrix_chart(model_results):
    """
    Visualize correct and incorrect predictions
    for a selected model.
    """

    # Rows represent actual outcomes.
    # Columns represent predicted outcomes.
    matrix = [
        [
            int(model_results["tn"]),
            int(model_results["fp"])
        ],
        [
            int(model_results["fn"]),
            int(model_results["tp"])
        ]
    ]

    # Use descriptive labels and formatted loan counts
    cell_labels = [
        [
            f"Correct prediction<br>{matrix[0][0]:,}",
            f"False alarm<br>{matrix[0][1]:,}"
        ],
        [
            f"Missed default<br>{matrix[1][0]:,}",
            f"Correct prediction<br>{matrix[1][1]:,}"
        ]
    ]

    # Encode correctness rather than loan volume
    correctness = [
        [1, 0],
        [0, 1]
    ]

    fig = px.imshow(
        correctness,
        x=[
            "Predicted repayment",
            "Predicted default"
        ],
        y=[
            "Actually repaid",
            "Actually defaulted"
        ],
        color_continuous_scale=[
            [0, "#EAD6D9"],
            [1, "#E3EDE6"]
        ],
        zmin=0,
        zmax=1,
        aspect="auto"
    )

    # Display labels and counts directly in each cell
    fig.update_traces(
        text=cell_labels,
        texttemplate="%{text}",
        textfont=dict(
            size=14,
            color="#29352E"
        ),
        customdata=matrix,
        hovertemplate=(
            "%{y}<br>"
            "%{x}<br>"
            "Loans: %{customdata:,}"
            "<extra></extra>"
        ),
        xgap=4,
        ygap=4
    )

    fig.update_layout(
        coloraxis_showscale=False,
        xaxis_title=None,
        yaxis_title=None
    )

    fig.update_xaxes(
        side="top",
        showgrid=False,
        tickangle=0
    )

    fig.update_yaxes(
        showgrid=False,
        tickangle=0
    )

    return style_chart(fig, height=320)

# --------------------------------------------------
# PIPELINE RECORD COUNTS
# --------------------------------------------------

def pipeline_record_chart(raw_rows, clean_rows, eligible_rows):
    """
    Compare record counts across the data pipeline,
    from raw ingestion to model eligibility.
    """

    stages = [
        "Raw records",
        "Cleaned records",
        "Eligible for modeling"
    ]

    counts = [
        raw_rows,
        clean_rows,
        eligible_rows
    ]

    # Calculate the percentage retained at each stage
    percentages = [
        count / raw_rows * 100
        for count in counts
    ]

    fig = px.bar(
        x=counts,
        y=stages,
        orientation="h",
        color=stages,
        text=counts,
        color_discrete_map={
            "Raw records": "#245744",
            "Cleaned records": "#245744",
            "Eligible for modeling": "#A65D70"
        }
    )

    # Include counts and retention rates in tooltips
    fig.update_traces(
        texttemplate="%{x:,}",
        textposition="outside",
        cliponaxis=False,
        hovertemplate=(
            "%{y}<br>"
            "Records: %{x:,}"
            "<extra></extra>"
        )
    )

    fig.update_layout(
        showlegend=False,
        xaxis_title="Number of records",
        yaxis_title=None,
        xaxis_range=[0, raw_rows * 1.25],
        yaxis=dict(
            categoryorder="array",
            categoryarray=stages,
            autorange="reversed"
        )
    )

    fig.update_xaxes(
        tickformat=",d"
    )

    return style_chart(fig, height=300)

# --------------------------------------------------
# MISSING BORROWER INFORMATION
# --------------------------------------------------

def missing_values_chart(null_counts, clean_rows):
    """
    Visualize missing borrower information after
    data cleaning, excluding repayment outcomes.
    """

    # Translate database column names into
    # reader-friendly labels
    field_labels = {
        "emp_length": "Employment length",
        "dti": "Debt-to-income ratio",
        "annual_income": "Annual income"
    }

    fields = []
    counts = []
    percentages = []

    # Calculate the missing-value rate for each field
    for column, label in field_labels.items():

        count = null_counts[column]

        fields.append(label)
        counts.append(count)
        percentages.append(count / clean_rows * 100)

    # Avoid displaying small nonzero values as 0%
    text_labels = [
        "<0.01%" if 0 < value < 0.01
        else f"{value:.2f}%"
        for value in percentages
    ]

    fig = px.bar(
        x=percentages,
        y=fields,
        orientation="h",
        text=text_labels,
        color_discrete_sequence=["#245744"]
    )

    # Display exact missing counts in hover tooltips
    fig.update_traces(
        textposition="outside",
        cliponaxis=False,
        customdata=counts,
        hovertemplate=(
            "%{y}<br>"
            "Missing records: %{customdata:,}<br>"
            "Missing rate: %{x:.4f}%"
            "<extra></extra>"
        )
    )

    fig.update_layout(
        showlegend=False,
        xaxis_title="Percentage of cleaned records",
        yaxis_title=None,
        xaxis_range=[
            0,
            max(max(percentages) * 1.25, 1)
        ],
        yaxis=dict(
            categoryorder="array",
            categoryarray=fields,
            autorange="reversed"
        )
    )

    fig.update_xaxes(
        ticksuffix="%"
    )

    return style_chart(fig, height=280)