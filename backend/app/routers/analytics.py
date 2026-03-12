"""Router for analytics endpoints.

Each endpoint performs SQL aggregation queries on the interaction data
populated by the ETL pipeline. All endpoints require a lab query
parameter to filter results by lab (e.g., "lab-01").
"""

from fastapi import APIRouter, Depends, Query
from sqlmodel.ext.asyncio.session import AsyncSession
from sqlmodel import select, func, case, cast, Float

from app.database import get_session
from app.models.item import ItemRecord
from app.models.interaction import InteractionLog
from app.models.learner import Learner

router = APIRouter()

def format_lab_query_string(lab_code: str) -> str:
    """Parses 'lab-01' into 'Lab 01' for database text search."""
    parts = lab_code.split('-')
    if len(parts) > 1:
        return f"Lab {parts[1]}"
    return lab_code

@router.get("/scores")
async def get_scores(
    lab: str = Query(..., description="Lab identifier, e.g. 'lab-01'"),
    session: AsyncSession = Depends(get_session),
):
    """Score distribution histogram for a given lab."""
    search_title = format_lab_query_string(lab)

    # Ищем ID нужной лабы
    find_lab_q = select(ItemRecord.id).where(
        ItemRecord.title.contains(search_title), 
        ItemRecord.parent_id.is_(None)
    )
    current_lab_id = (await session.exec(find_lab_q)).first()

    if current_lab_id is None:
        return [{"bucket": rng, "count": 0} for rng in ["0-25", "26-50", "51-75", "76-100"]]

    score_case = case(
        (InteractionLog.score <= 25, "0-25"),
        (InteractionLog.score <= 50, "26-50"),
        (InteractionLog.score <= 75, "51-75"),
        else_="76-100"
    )
    
    main_query = select(
        score_case.label("bucket_range"),
        func.count(InteractionLog.id).label("total_count")
    ).where(
        InteractionLog.item_id.in_(
            select(ItemRecord.id).where(ItemRecord.parent_id == current_lab_id)
        ),
        InteractionLog.score.is_not(None)
    ).group_by("bucket_range")

    rows = (await session.exec(main_query)).all()
    counts_map = {row.bucket_range: row.total_count for row in rows}

    return [
        {"bucket": "0-25", "count": counts_map.get("0-25", 0)},
        {"bucket": "26-50", "count": counts_map.get("26-50", 0)},
        {"bucket": "51-75", "count": counts_map.get("51-75", 0)},
        {"bucket": "76-100", "count": counts_map.get("76-100", 0)},
    ]

@router.get("/pass-rates")
async def get_pass_rates(
    lab: str = Query(..., description="Lab identifier, e.g. 'lab-01'"),
    session: AsyncSession = Depends(get_session),
):
    """Per-task pass rates for a given lab."""
    search_title = format_lab_query_string(lab)
    
    find_lab_q = select(ItemRecord.id).where(
        ItemRecord.title.contains(search_title), 
        ItemRecord.parent_id.is_(None)
    )
    current_lab_id = (await session.exec(find_lab_q)).first()

    if current_lab_id is None:
        return []

    stats_query = select(
        ItemRecord.title.label("task_name"),
        func.round(cast(func.avg(InteractionLog.score), Float), 1).label("average"),
        func.count(InteractionLog.id).label("total_attempts")
    ).join(
        InteractionLog, ItemRecord.id == InteractionLog.item_id
    ).where(
        ItemRecord.parent_id == current_lab_id
    ).group_by(
        ItemRecord.id, ItemRecord.title
    ).order_by(ItemRecord.title)

    records = (await session.exec(stats_query)).all()
    return [
        {
            "task": rec.task_name, 
            "avg_score": float(rec.average) if rec.average is not None else 0.0, 
            "attempts": rec.total_attempts
        } 
        for rec in records
    ]

@router.get("/timeline")
async def get_timeline(
    lab: str = Query(..., description="Lab identifier, e.g. 'lab-01'"),
    session: AsyncSession = Depends(get_session),
):
    """Submissions per day for a given lab."""
    search_title = format_lab_query_string(lab)
    
    current_lab_id = (await session.exec(
        select(ItemRecord.id).where(ItemRecord.title.contains(search_title), ItemRecord.parent_id.is_(None))
    )).first()
    if current_lab_id is None:
        return []

    timeline_query = select(
        func.date(InteractionLog.created_at).label("submit_date"),
        func.count(InteractionLog.id).label("daily_count")
    ).where(
        InteractionLog.item_id.in_(
            select(ItemRecord.id).where(ItemRecord.parent_id == current_lab_id)
        )
    ).group_by(
        func.date(InteractionLog.created_at)
    ).order_by("submit_date")

    timeline_rows = (await session.exec(timeline_query)).all()
    return [{"date": str(row.submit_date), "submissions": row.daily_count} for row in timeline_rows]

@router.get("/groups")
async def get_groups(
    lab: str = Query(..., description="Lab identifier, e.g. 'lab-01'"),
    session: AsyncSession = Depends(get_session),
):
    """Per-group performance for a given lab."""
    search_title = format_lab_query_string(lab)
    
    current_lab_id = (await session.exec(
        select(ItemRecord.id).where(ItemRecord.title.contains(search_title), ItemRecord.parent_id.is_(None))
    )).first()

    if not current_lab_id:
        return []

    groups_query = select(
        Learner.student_group.label("grp_name"),
        func.round(cast(func.avg(InteractionLog.score), Float), 1).label("mean_score"),
        func.count(func.distinct(InteractionLog.learner_id)).label("unique_students")
    ).join(
        InteractionLog, Learner.id == InteractionLog.learner_id
    ).where(
        InteractionLog.item_id.in_(
            select(ItemRecord.id).where(ItemRecord.parent_id == current_lab_id)
        )
    ).group_by(
        Learner.student_group
    ).order_by(Learner.student_group)

    group_records = (await session.exec(groups_query)).all()
    return [
        {
            "group": r.grp_name, 
            "avg_score": float(r.mean_score) if r.mean_score is not None else 0.0, 
            "students": r.unique_students
        } 
        for r in group_records
    ]
