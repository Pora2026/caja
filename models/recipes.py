"""Recetas: qué materia prima lleva cada producto, para calcular cuánto se puede hacer con el stock."""
from __future__ import annotations

from extensions import db


class Recipe(db.Model):
    __tablename__ = "recipe"

    id = db.Column(db.Integer, primary_key=True)
    product_id = db.Column(db.Integer, db.ForeignKey("pos_product.id"), unique=True, nullable=False)
    yield_qty = db.Column(db.Float, nullable=False, default=1)   # cuánto sale con estas cantidades
    yield_unit = db.Column(db.String(8), nullable=False, default="UNIT")  # KG / UNIT / DOCENA
    note = db.Column(db.String(200))


class RecipeItem(db.Model):
    __tablename__ = "recipe_item"

    id = db.Column(db.Integer, primary_key=True)
    recipe_id = db.Column(db.Integer, db.ForeignKey("recipe.id"), nullable=False, index=True)
    supply_id = db.Column(db.Integer, db.ForeignKey("supply.id"), nullable=False)
    qty = db.Column(db.Float, nullable=False)   # en la unidad del insumo
