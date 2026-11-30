import os

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

DATA = "/home/work/data/exports/"

st.set_page_config(page_title="Lakehouse E-commerce", layout="wide")


@st.cache_data
def charger(nom):
    chemin = os.path.join(DATA, nom + ".csv")
    if not os.path.exists(chemin):
        return None
    return pd.read_csv(chemin)


def fmt(x, d=2):
    s = f"{x:,.{d}f}"
    return s.replace(",", " ").replace(".", ",")


NOMS = ["kpi_m1_pareto", "kpi_m1_mensuel", "kpi_m2_region", "kpi_m2_etat",
        "kpi_m3_statut", "kpi_m3_tranche", "kpi_m4_reachat_cohorte",
        "kpi_m4_segment", "kpi_m5_statut"]
d = {n: charger(n) for n in NOMS}
manquants = [n for n, v in d.items() if v is None]
if manquants:
    st.error("Fichiers d'export manquants dans data/exports : " + ", ".join(manquants))
    st.stop()

st.title("Lakehouse E-commerce : tableau de bord")
st.caption("Données Olist (2016 à 2018), tables Gold du pipeline Médaillon. "
           "Les chiffres sont des constats descriptifs : les causes ne sont pas établies.")

tabs = st.tabs(["Vue d'ensemble", "Ventes (M1)", "Livraison (M2)", "Satisfaction (M3)",
                "Clients (M4)", "Statuts (M5)"])

# ---------------------------------------------------------------- Vue d'ensemble
with tabs[0]:
    par, reg, sta = d["kpi_m1_pareto"], d["kpi_m2_region"], d["kpi_m3_statut"]
    ca_total = par["ca"].sum()
    n80 = int(par["dans_les_80"].sum())
    taux_global = (reg["taux_retard"] * reg["n_commandes"]).sum() / reg["n_commandes"].sum()
    note = sta[sta["perimetre"] == "tous_avis"].set_index("statut")["note_moyenne"]
    note = note[~note.index.duplicated()]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("CA des ventes (R$)", fmt(ca_total))
    c2.metric("Catégories faisant 80 % du CA", f"{n80} sur {len(par)}")
    c3.metric("Taux de retard de livraison", f"{fmt(taux_global * 100, 2)} %")
    if "a_l_heure" in note.index and "en_retard" in note.index:
        c4.metric("Note moyenne : à l'heure / en retard",
                  f"{fmt(note['a_l_heure'], 2)} / {fmt(note['en_retard'], 2)}")
    st.caption("Taux de retard : moyenne des taux par région pondérée par le nombre de commandes livrées "
               "avec un délai calculé.")

# ---------------------------------------------------------------- M1
with tabs[1]:
    st.subheader("Concentration du chiffre d'affaires par catégorie (Pareto)")
    p = d["kpi_m1_pareto"].sort_values("rang")
    couleurs = ["#2a6fdb" if v else "#b8c4d6" for v in p["dans_les_80"]]
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_trace(go.Bar(x=p["category_en"], y=p["ca"], marker_color=couleurs, name="CA"),
                  secondary_y=False)
    fig.add_trace(go.Scatter(x=p["category_en"], y=p["part_cumulee"] * 100, mode="lines",
                             name="Part cumulée (%)", line=dict(color="#e07b00")),
                  secondary_y=True)
    fig.add_hline(y=80, line_dash="dot", secondary_y=True)
    fig.update_yaxes(title_text="CA (R$)", secondary_y=False)
    fig.update_yaxes(title_text="Part cumulée (%)", range=[0, 100], secondary_y=True)
    fig.update_layout(height=480, legend=dict(orientation="h"), margin=dict(t=30))
    st.plotly_chart(fig, use_container_width=True)
    st.caption("Barres bleues : catégories nécessaires pour atteindre 80 % du CA. "
               f"Périmètre : {', '.join(p['perimetre'].unique())}.")
    with st.expander("Voir la table"):
        st.dataframe(p, use_container_width=True, hide_index=True)

    st.subheader("Évolution mensuelle")
    m = d["kpi_m1_mensuel"]
    st.caption("Périmètre : " + ", ".join(m["perimetre"].unique()))
    tot = m.drop_duplicates("year_month").set_index("year_month")["ca_mois"].sort_index()
    n_top = st.slider("Nombre de catégories affichées", 3, 10, 5)
    top = m.groupby("category_en")["ca"].sum().nlargest(n_top).index
    pivot = (m[m["category_en"].isin(top)]
             .pivot_table(index="year_month", columns="category_en", values="ca",
                          aggfunc="sum", fill_value=0)
             .reindex(tot.index, fill_value=0))
    pivot["autres catégories"] = (tot - pivot.sum(axis=1)).clip(lower=0)
    long = pivot.reset_index().melt(id_vars="year_month", var_name="catégorie", value_name="CA (R$)")
    fig2 = px.bar(long, x="year_month", y="CA (R$)", color="catégorie",
                  labels={"year_month": "Mois"})
    fig2.update_layout(height=450, legend=dict(orientation="h"), margin=dict(t=30))
    st.plotly_chart(fig2, use_container_width=True)

# ---------------------------------------------------------------- M2
with tabs[2]:
    st.subheader("Taux de commandes livrées en retard")
    st.caption("Barres d'erreur : intervalle de confiance à 95 % (méthode de Wilson).")

    def prep(df):
        return df.assign(taux=df["taux_retard"] * 100,
                         haut=(df["ic95_haut"] - df["taux_retard"]) * 100,
                         bas=(df["taux_retard"] - df["ic95_bas"]) * 100)

    r = prep(d["kpi_m2_region"]).sort_values("taux", ascending=False)
    figr = px.bar(r, x="region", y="taux", error_y="haut", error_y_minus="bas",
                  labels={"taux": "Taux de retard (%)", "region": "Région"})
    figr.update_layout(height=400, margin=dict(t=30))
    st.plotly_chart(figr, use_container_width=True)

    e = prep(d["kpi_m2_etat"]).sort_values("taux", ascending=False)
    fige = px.bar(e, x="customer_state", y="taux", color="region", error_y="haut", error_y_minus="bas",
                  labels={"taux": "Taux de retard (%)", "customer_state": "État"})
    fige.update_layout(height=450, legend=dict(orientation="h"), margin=dict(t=30))
    st.plotly_chart(fige, use_container_width=True)

    st.subheader("Délais de livraison (jours)")
    cols = ["region", "n_commandes", "delai_moyen", "delai_median", "delai_p90", "delai_promis_moyen"]
    st.dataframe(d["kpi_m2_region"][cols], use_container_width=True, hide_index=True)

# ---------------------------------------------------------------- M3
with tabs[3]:
    st.subheader("Note moyenne selon le statut de livraison")
    s = d["kpi_m3_statut"]
    figs = px.bar(s, x="statut", y="note_moyenne", color="perimetre", barmode="group",
                  error_y="marge95_note",
                  labels={"note_moyenne": "Note moyenne (1 à 5)", "statut": "Statut",
                          "perimetre": "Périmètre"})
    figs.update_layout(height=380, margin=dict(t=30))
    st.plotly_chart(figs, use_container_width=True)

    st.subheader("Note moyenne selon la tranche de retard")
    t = d["kpi_m3_tranche"].sort_values(["tranche_retard", "perimetre"])
    figt = px.bar(t, x="tranche_retard", y="note_moyenne", color="perimetre", barmode="group",
                  error_y="marge95_note",
                  labels={"note_moyenne": "Note moyenne (1 à 5)", "tranche_retard": "Tranche de retard",
                          "perimetre": "Périmètre"})
    figt.update_layout(height=420, legend=dict(orientation="h"), margin=dict(t=30))
    st.plotly_chart(figt, use_container_width=True)
    st.dataframe(t[["tranche_retard", "perimetre", "n_avis", "note_moyenne", "part_notes_1_2", "part_notes_5"]],
                 use_container_width=True, hide_index=True)
    st.info("Constat, pas explication : 74,46 % des avis de commandes en retard sont antérieurs à la date "
            "de livraison enregistrée. L'écart de note ne peut donc pas être lu comme l'effet direct du retard.")

# ---------------------------------------------------------------- M4
with tabs[4]:
    st.subheader("Taux de rachat à 90 jours, par mois de première commande")
    c = d["kpi_m4_reachat_cohorte"].sort_values("mois_premiere_commande")
    figc = px.line(c, x="mois_premiere_commande", y=c["taux_reachat_90j"] * 100, markers=True,
                   labels={"y": "Taux de rachat à 90 jours (%)", "mois_premiere_commande": "Mois"})
    figc.update_layout(height=380, margin=dict(t=30))
    st.plotly_chart(figc, use_container_width=True)
    st.caption(f"Horizon fixe de {int(c['horizon_j'].iloc[0])} jours ; "
               f"fin de référence des données : {c['fin_reference'].iloc[0]}.")

    st.subheader("Segments de clients (RFM)")
    sg = d["kpi_m4_segment"].copy()
    sg["segment"] = sg["segment"].str.replace("_", " ")
    longs = sg.melt(id_vars="segment", value_vars=["part_clients", "part_ca"],
                    var_name="indicateur", value_name="part")
    longs["part"] = longs["part"] * 100
    longs["indicateur"] = longs["indicateur"].map({"part_clients": "Part des clients (%)",
                                                   "part_ca": "Part du CA (%)"})
    figg = px.bar(longs, y="segment", x="part", color="indicateur", barmode="group", orientation="h",
                  labels={"part": "Part (%)", "segment": ""})
    figg.update_layout(height=460, legend=dict(orientation="h"), margin=dict(t=30))
    st.plotly_chart(figg, use_container_width=True)
    st.dataframe(sg[["segment", "n_clients", "ca", "montant_moyen", "recence_moyenne", "frequence_moyenne"]],
                 use_container_width=True, hide_index=True)

# ---------------------------------------------------------------- M5
with tabs[5]:
    st.subheader("Répartition des commandes par statut")
    st5 = d["kpi_m5_statut"].sort_values("n", ascending=False)
    log = st.checkbox("Échelle logarithmique", value=True)
    fig5 = px.bar(st5, x="order_status", y="n", log_y=log,
                  labels={"n": "Nombre de commandes", "order_status": "Statut"})
    fig5.update_layout(height=400, margin=dict(t=30))
    st.plotly_chart(fig5, use_container_width=True)
    st.dataframe(st5, use_container_width=True, hide_index=True)