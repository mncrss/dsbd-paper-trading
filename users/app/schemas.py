from pydantic import BaseModel, ConfigDict, EmailStr

class UserIn(BaseModel):
    email: EmailStr

class UserOut(BaseModel):
    id: int