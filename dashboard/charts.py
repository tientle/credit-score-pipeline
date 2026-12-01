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