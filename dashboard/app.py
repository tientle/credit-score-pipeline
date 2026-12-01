import streamlit as st

# Configure the browser tab and dashboard layout
st.set_page_config(
    page_title="Beyond the Credit Score",
    page_icon="📊",
    layout="wide"
)

# Dashboard title and research question
st.title("Beyond the Credit Score")

st.markdown(
    """
    Evaluating creditworthiness beyond traditional credit scores.

    Can borrower characteristics and economic conditions improve
    our ability to predict loan default?
    """
)

# Sidebar navigation
st.sidebar.title("Navigation")

page = st.sidebar.radio(
    "Explore the dashboard",
    [
        "Overview",
        "Borrower Insights",
        "Loan Pricing",
        "Model Comparison",
        "Data Quality"
    ]
)

# Display the selected section
st.header(page)

# Placeholder until each section is implemented
st.info("This section is under development.")